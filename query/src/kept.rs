//! The tables a reader has, and the ones it finds in a catalog.
//!
//! A reader is started with the tables it is told: they are of the default
//! workspace, and a question names one alone or as `default.<table>`. With
//! a catalog (`SIGLAKE_CATALOG`) a question may also name any table the
//! catalog keeps, as `namespace.table`, and one of the catalog's default
//! workspace by its name alone where the reader was started with none of
//! that name: the reader asks the catalog where the table is the first time
//! a question names it, tells its shape from its metadata, and from then on
//! has it as it has the tables it was started with, followed for newer
//! versions and counted with them. So a table a server made when a request
//! first named it can be asked without a reader being started again, and a
//! reader need not be told a workspace's tables one by one. A name a
//! question only calls for rows (`range(1, 5)`) is not looked for.
//!
//! Of the tables it finds so a reader keeps as many as it is told
//! (`--tables-kept`): past them the one asked about longest ago is let go
//! of ([`Registry::let_go`]), with all that is held of it, and found again
//! when a question next names it. Where its metadata was is remembered
//! ([`Seen`]), so that a reader answers for every table it has read while the
//! catalog cannot be asked.
//!
//! Nothing here says who may ask which table: a reader answers for every
//! table of the catalog it is given. What is kept here is which workspace
//! each table is of, which is what a token is checked against once a
//! question's plan is made ([`crate::Engine::workspaces_asked`] reads the
//! question's words before that).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock, Weak};

use anyhow::Context;
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::error::{DataFusionError, Result};
use siglake::batch::Shape;
use siglake::catalog::{Catalog, TableName};
use siglake::sink::Store;

use crate::provider::LogsTable;
use crate::Maker;

/// The tables a reader has, each with the name questions call it by. It
/// grows as tables are found in the catalog, and past the most it is to
/// keep of those it lets go of the ones asked about longest ago.
#[derive(Default)]
pub struct Registry {
    tables: RwLock<Tables>,
    /// The most tables found in the catalog that are kept, and the most
    /// bytes they may hold together ([`LogsTable::own_bytes`]). 0: every one,
    /// and any number.
    most: usize,
    most_bytes: u64,
    /// What the tables hold together of their files' metadata, and those
    /// found in the catalog of themselves, as each was last measured
    /// ([`Registry::measure`]).
    metadata_bytes: AtomicU64,
    own_bytes: AtomicU64,
    /// The tables that may hold something else than when they were last
    /// measured: those a question has named since, or still holds, and those
    /// a later version was found of. They are not held by it: one that is let
    /// go of may be among them, where what a question left to be done has
    /// something of it still, and it is freed then, and not when the next
    /// question has ended, which is when these are measured.
    touched: Mutex<Vec<Weak<Kept>>>,
    /// How many have been let go of.
    let_go: AtomicU64,
    /// Where each that was let go of was last seen, for as long as the
    /// catalog does not say it has none of the name.
    seen: Mutex<HashMap<TableName, Seen>>,
    /// For tests: how often every table was gone through ([`Registry::all`]).
    #[cfg(test)]
    pub(crate) gone_through: AtomicU64,
}

/// What is kept of a table that was let go of: where the metadata of the
/// last version questions were answered from is, and which columns it has.
/// Some 300 bytes with its name.
struct Seen {
    metadata: Box<str>,
    shape: Shape,
}

#[derive(Default)]
struct Tables {
    /// Each by the number it was given as it was added, and so in the
    /// order they were added in.
    kept: BTreeMap<u64, Arc<Kept>>,
    next: u64,
    /// The number of each found in the catalog, by its name there: not by
    /// the two parts of it put together, which other names may come to too.
    found: HashMap<TableName, u64>,
    /// The number of each by where its [`LogsTable`] is in memory, which is
    /// its own for as long as it is kept: how a plan's table is known.
    placed: HashMap<usize, u64>,
    /// The numbers of those questions call by each name: one, but where
    /// two names of the catalog come to the same put together.
    named: HashMap<String, Vec<u64>>,
}

/// One of a reader's tables. Whoever goes through them all holds these, and
/// a question the tables themselves: only what a question holds is kept from
/// being let go of.
pub(crate) struct Kept {
    /// The name questions call it by.
    pub(crate) name: String,
    /// Its name in the catalog, for one found there.
    found: Option<TableName>,
    /// The workspace it is of: said when the table is added, by what adds
    /// it, and not read out of its name.
    workspace: String,
    pub(crate) table: Arc<LogsTable>,
    /// When a question last named it ([`crate::index::asked_now`]).
    asked: AtomicU64,
    /// Whether it is among [`Registry::touched`], and what it held of its
    /// files' metadata and of itself when it was last measured.
    touched: AtomicBool,
    metadata_bytes: AtomicU64,
    own_bytes: AtomicU64,
}

/// The tables asked about last that are kept whatever they hold: past
/// them the most bytes are held to. A table whose list alone is more than
/// that would else be read again for every question about it.
const KEPT_WHATEVER: usize = 16;

impl Tables {
    fn add(&mut self, name: String, workspace: String, found: Option<TableName>, table: Arc<LogsTable>) -> Arc<Kept> {
        if let Some(found) = &found {
            self.found.insert(found.clone(), self.next);
        }
        self.placed.insert(Arc::as_ptr(&table) as usize, self.next);
        self.named.entry(name.clone()).or_default().push(self.next);
        let added = Arc::new(Kept { name, found, workspace, table, asked: AtomicU64::new(crate::index::asked_now()), touched: AtomicBool::new(false), metadata_bytes: AtomicU64::new(0), own_bytes: AtomicU64::new(0) });
        self.kept.insert(self.next, added.clone());
        self.next += 1;
        added
    }

    fn take(&mut self, number: u64) -> Option<Arc<Kept>> {
        let one = self.kept.remove(&number)?;
        if let Some(name) = &one.found {
            self.found.remove(name);
        }
        self.placed.remove(&(Arc::as_ptr(&one.table) as usize));
        if let Some(numbers) = self.named.get_mut(&one.name) {
            numbers.retain(|of| *of != number);
            if numbers.is_empty() {
                self.named.remove(&one.name);
            }
        }
        Some(one)
    }
}

impl Registry {
    /// A registry of `tables`, for a rule that is given its tables at once.
    pub fn of(tables: Vec<Arc<LogsTable>>) -> Registry {
        let registry = Registry::default();
        for table in tables {
            registry.add(String::new(), siglake::server::DEFAULT_WORKSPACE.to_string(), table);
        }
        registry
    }

    /// An empty one that keeps no more than `most` of the tables found in
    /// the catalog once no question holds them, and no more than hold
    /// `most_bytes` together. 0: every one.
    pub(crate) fn keeping(most: usize, most_bytes: u64) -> Registry {
        Registry { most, most_bytes, ..Registry::default() }
    }

    /// `one` may hold something else from now on.
    pub(crate) fn touch(&self, one: &Arc<Kept>) {
        if !one.touched.swap(true, Relaxed) {
            self.touched.lock().expect("the tables touched").push(Arc::downgrade(one));
        }
    }

    /// The tables touched since this was last asked, but for those let go of
    /// since. Each is measured by whoever asks ([`Registry::measure`]).
    pub(crate) fn touched(&self) -> Vec<Arc<Kept>> {
        let touched = std::mem::take(&mut *self.touched.lock().expect("the tables touched"));
        let touched: Vec<Arc<Kept>> = touched.iter().filter_map(Weak::upgrade).collect();
        for one in &touched {
            one.touched.store(false, Relaxed);
        }
        touched
    }

    /// Count what each of `tables` holds now in the place of what it held
    /// when it was last measured. One that something under way holds may
    /// hold something else by the time that ends, and stays touched. One
    /// that was let go of meanwhile counts for nothing any more.
    ///
    /// By a settling alone, of which there is one at a time.
    pub(crate) fn measure(&self, tables: &[Arc<Kept>]) {
        let kept: Vec<&Arc<Kept>> = {
            let there = self.tables.read().expect("the tables");
            tables.iter().filter(|one| there.placed.contains_key(&(Arc::as_ptr(&one.table) as usize))).collect()
        };
        for one in kept {
            // One the reader was started with is held by the context questions are asked in as well.
            if !one.table.still(if one.found.is_some() { 1 } else { 2 }) {
                self.touch(one);
            }
            let counted = [(&one.metadata_bytes, &self.metadata_bytes, one.table.metadata_bytes()), (&one.own_bytes, &self.own_bytes, if one.found.is_some() { one.table.own_bytes() } else { 0 })];
            for (last, sum, now) in counted {
                sum.fetch_add(now.wrapping_sub(last.swap(now, Relaxed)), Relaxed);
            }
        }
    }

    /// What the tables hold of their files' metadata, as last measured.
    pub(crate) fn metadata_bytes(&self) -> u64 {
        self.metadata_bytes.load(Relaxed)
    }

    /// Add `table` under `name`, a table of `workspace` that the reader is
    /// started with: the default one, wherever the table is kept. It is
    /// kept for as long as the reader runs.
    pub(crate) fn add(&self, name: String, workspace: String, table: Arc<LogsTable>) {
        self.tables.write().expect("the tables").add(name, workspace, None, table);
    }

    /// Add `table`, found in the catalog under `name`, whose workspace is
    /// its namespace. It holds its list of files as soon as it is read, and
    /// the question that names it may be refused before it has a plan.
    pub(crate) fn add_found(&self, name: &TableName, table: Arc<LogsTable>) {
        let added = self.tables.write().expect("the tables").add(name.to_string(), name.namespace.clone(), Some(name.clone()), table);
        self.touch(&added);
    }

    /// The table found in the catalog under `name`, if it is kept, which a
    /// question names now.
    fn found(&self, name: &TableName) -> Option<Arc<LogsTable>> {
        let tables = self.tables.read().expect("the tables");
        let kept = tables.kept.get(tables.found.get(name)?)?;
        kept.asked.store(crate::index::asked_now(), Relaxed);
        self.touch(kept);
        Some(kept.table.clone())
    }

    /// The names of the tables found in the catalog's namespace `of`.
    fn found_in(&self, of: &str) -> Vec<String> {
        self.tables.read().expect("the tables").found.keys().filter(|name| name.namespace == of).map(|name| name.table.clone()).collect()
    }

    /// The namespaces of the catalog a table was found in, some of them
    /// more than once.
    fn namespaces(&self) -> Vec<String> {
        self.tables.read().expect("the tables").found.keys().map(|name| name.namespace.clone()).collect()
    }

    /// Take out the tables found in the catalog that are more than are
    /// kept, by their number or by what they hold: those a question named
    /// longest ago, and none that a question holds. What is returned is freed
    /// where it is dropped.
    ///
    /// A question holds the tables it reads from when it finds them until it
    /// has ended ([`crate::Begun::tables`]), so none is taken from under it,
    /// and there may be more than are kept for as long as questions hold
    /// them. A question has a table of [`Registry::found`] alone, under this
    /// lock, so one that nothing but its [`Kept`] holds is no question's
    /// when it is taken out, and a question that names it a moment later
    /// finds it in the catalog, as it is there then.
    pub(crate) fn let_go(&self) -> Vec<Arc<Kept>> {
        let past = |tables: &Tables| if self.most == 0 { 0 } else { tables.found.len().saturating_sub(self.most) };
        let held = self.own_bytes.load(Relaxed);
        let mut past_bytes = if self.most_bytes == 0 { 0 } else { held.saturating_sub(self.most_bytes) };
        {
            let tables = self.tables.read().expect("the tables");
            if past(&tables) == 0 && (past_bytes == 0 || tables.found.len() <= KEPT_WHATEVER) {
                return Vec::new();
            }
        }
        let mut tables = self.tables.write().expect("the tables");
        let (past, over) = (past(&tables), tables.found.len().saturating_sub(KEPT_WHATEVER));
        let idle = tables.kept.iter().filter(|(_, one)| one.found.is_some() && Arc::strong_count(&one.table) == 1);
        let mut idle: Vec<(u64, u64, u64)> = idle.map(|(number, one)| (one.asked.load(Relaxed), *number, one.own_bytes.load(Relaxed))).collect();
        if past_bytes == 0 && past < idle.len() {
            idle.select_nth_unstable(past);
            idle.truncate(past);
        } else {
            idle.sort_unstable();
        }
        let mut gone: Vec<Arc<Kept>> = Vec::new();
        for (_, number, bytes) in idle {
            if gone.len() >= past && (past_bytes == 0 || gone.len() >= over) {
                break;
            }
            past_bytes = past_bytes.saturating_sub(bytes);
            gone.extend(tables.take(number));
        }
        // Before anyone can find a table missing that is not here yet.
        let mut seen = self.seen.lock().expect("the tables seen");
        for one in &gone {
            if let (Some(name), Some((metadata, shape))) = (&one.found, one.table.seen()) {
                seen.insert(name.clone(), Seen { metadata, shape });
            }
        }
        drop(seen);
        drop(tables);
        for one in &gone {
            self.metadata_bytes.fetch_sub(one.metadata_bytes.load(Relaxed), Relaxed);
            self.own_bytes.fetch_sub(one.own_bytes.load(Relaxed), Relaxed);
            // And what the process keeps of the table's gathered manifests,
            // which nothing else lets go of once no reader holds the table.
            one.table.let_go_of_gathered();
        }
        if !gone.is_empty() && self.let_go.fetch_add(gone.len() as u64, Relaxed) == 0 {
            let why = match gone.len() > past {
                true => format!("the tables found in the catalog hold {} MiB, more than {} (--tables-kept-mib)", held >> 20, self.most_bytes >> 20),
                false => format!("more than {} tables were found in the catalog (--tables-kept)", self.most),
            };
            eprintln!("{why}: those asked about longest ago are let go of from here on, and a table found is no longer said");
        }
        gone
    }

    /// Where the table `name`, which was let go of, was last seen.
    fn seen(&self, name: &TableName) -> Option<(Box<str>, Shape)> {
        self.seen.lock().expect("the tables seen").get(name).map(|seen| (seen.metadata.clone(), seen.shape))
    }

    /// The catalog says that it has no table of this name.
    fn forget(&self, name: &TableName) {
        self.seen.lock().expect("the tables seen").remove(name);
    }

    /// The most tables found in the catalog that are kept (0: every one),
    /// how many there are now, and how many have been let go of.
    pub(crate) fn kept(&self) -> (usize, usize, u64) {
        (self.most, self.tables.read().expect("the tables").found.len(), self.let_go.load(Relaxed))
    }

    /// What the tables found in the catalog hold of themselves, as last
    /// measured, and the most they may (0: any number).
    pub(crate) fn kept_bytes(&self) -> (u64, u64) {
        (self.own_bytes.load(Relaxed), self.most_bytes)
    }

    /// `table`, if it is one of these: the very table, not one of the same
    /// name or place.
    pub(crate) fn of_these(&self, table: &LogsTable) -> Option<Arc<Kept>> {
        let tables = self.tables.read().expect("the tables");
        tables.kept.get(tables.placed.get(&(table as *const LogsTable as usize))?).cloned()
    }

    /// The table of these that `provider` is, if it is one, as a rule that
    /// looks at a plan's scan asks.
    pub(crate) fn scanned_by(&self, provider: &Arc<dyn TableProvider>) -> Option<Arc<LogsTable>> {
        self.of_these(provider.downcast_ref::<LogsTable>()?).map(|kept| kept.table.clone())
    }

    /// The tables questions call `name`.
    pub(crate) fn called(&self, name: &str) -> Vec<Arc<LogsTable>> {
        let tables = self.tables.read().expect("the tables");
        tables.named.get(name).into_iter().flatten().filter_map(|number| tables.kept.get(number)).map(|kept| kept.table.clone()).collect()
    }

    /// The workspace `table` is of, if it is one of these.
    pub(crate) fn workspace_of(&self, table: &LogsTable) -> Option<String> {
        self.of_these(table).map(|kept| kept.workspace.clone())
    }

    /// How many tables there are.
    pub(crate) fn len(&self) -> usize {
        self.tables.read().expect("the tables").kept.len()
    }

    /// The tables as they are now, to go through and not to hold: one may be
    /// let go of meanwhile. There may be thousands: no question does this
    /// while its asker waits.
    pub(crate) fn all(&self) -> Vec<Arc<Kept>> {
        #[cfg(test)]
        self.gone_through.fetch_add(1, Relaxed);
        self.tables.read().expect("the tables").kept.values().cloned().collect()
    }
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.tables.read().expect("the tables").kept.values().map(|kept| &kept.name)).finish()
    }
}

/// What a namespace's tables are found with.
struct Finder {
    catalog: Arc<Catalog>,
    maker: Arc<Maker>,
    registry: Arc<Registry>,
}

/// How many names of namespaces are remembered before those no question
/// holds are let go of ([`Namespaces`]).
const UNFOUND: usize = 256;

/// A reader's tables with the catalog's namespaces beside them: the schema
/// a question names is the default workspace's, where the tables the
/// reader was started with are and the catalog's of that workspace behind
/// them ([`Both`]), or else another namespace of the catalog.
pub(crate) struct Namespaces {
    own: Arc<dyn CatalogProvider>,
    finder: Arc<Finder>,
    asked: Mutex<HashMap<String, Arc<Namespace>>>,
}

impl Namespaces {
    pub(crate) fn new(own: Arc<dyn CatalogProvider>, catalog: Arc<Catalog>, maker: Arc<Maker>, registry: Arc<Registry>) -> Namespaces {
        Namespaces { own, finder: Arc::new(Finder { catalog, maker, registry }), asked: Mutex::new(HashMap::new()) }
    }
}

impl std::fmt::Debug for Namespaces {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the namespaces of the catalog at {}", self.finder.catalog.place())
    }
}

impl CatalogProvider for Namespaces {
    fn schema_names(&self) -> Vec<String> {
        let mut names = self.own.schema_names();
        names.extend(self.asked.lock().expect("the namespaces").keys().cloned());
        names.extend(self.finder.registry.namespaces());
        names.sort();
        names.dedup();
        names
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        // Whether the catalog has anything under the name is asked when a
        // table of it is: a namespace is there by having tables.
        let namespace = {
            let mut asked = self.asked.lock().expect("the namespaces");
            match asked.get(name) {
                Some(known) => known.clone(),
                None => {
                    // A name is remembered from the first asking, so that
                    // two questions that name a new workspace at once find
                    // its tables once. But any name can be asked of, and
                    // the tables found under one are the registry's to
                    // keep: those which no question holds now are let go
                    // of once there are [`UNFOUND`] names.
                    if asked.len() >= UNFOUND {
                        asked.retain(|_, known| Arc::strong_count(known) > 1);
                    }
                    let made = Arc::new_cyclic(|me| Namespace { me: me.clone(), name: name.to_string(), finder: self.finder.clone(), finding: tokio::sync::Mutex::new(()) });
                    asked.insert(name.to_string(), made.clone());
                    made
                }
            }
        };
        Some(match self.own.schema(name) {
            // The reader's own schema is the default workspace's: the
            // tables it was started with, and then the catalog's of that
            // workspace.
            Some(own) => Arc::new(Both { own, kept: namespace }),
            None => namespace,
        })
    }
}

/// The default workspace's tables: the ones the reader was started with,
/// which a name finds first, and the catalog's of that workspace. A table
/// is the same one named alone and as `default.<table>`.
#[derive(Debug)]
struct Both {
    own: Arc<dyn SchemaProvider>,
    kept: Arc<Namespace>,
}

#[async_trait]
impl SchemaProvider for Both {
    fn table_names(&self) -> Vec<String> {
        let mut names = self.own.table_names();
        names.extend(self.kept.table_names());
        names.sort();
        names.dedup();
        names
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        // A name the statement only calls for rows (`range(1, 5)`) is no
        // table's, though the planner asks for it as for one, and asks
        // here: a name alone is of the default workspace. So the catalog
        // is not asked for it. It would be asked by every question that
        // calls `generate_series`, would fail the question when it is
        // away, and a table it has of the name would be found and read
        // for an asker who named none.
        if crate::only_called(name) {
            return Ok(None);
        }
        match self.own.table(name).await? {
            Some(table) => Ok(Some(table)),
            None => self.kept.table(name).await,
        }
    }

    fn register_table(&self, name: String, table: Arc<dyn TableProvider>) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        self.own.register_table(name, table)
    }

    fn deregister_table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        self.own.deregister_table(name)
    }

    fn table_exist(&self, name: &str) -> bool {
        self.own.table_exist(name) || self.kept.table_exist(name)
    }
}

/// One namespace of the catalog, as a question's schema. The tables found
/// under it are the registry's: it has none of its own to keep.
struct Namespace {
    me: Weak<Namespace>,
    name: String,
    finder: Arc<Finder>,
    /// Held while a table is looked for, so that two questions that name a
    /// table for the first time at once make one table of it.
    finding: tokio::sync::Mutex<()>,
}

impl std::fmt::Debug for Namespace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the namespace {} of the catalog at {}", self.name, self.finder.catalog.place())
    }
}

impl Namespace {
    fn named(&self, table: &str) -> TableName {
        TableName { namespace: self.name.clone(), table: table.to_string() }
    }

    fn had(&self, table: &str) -> Option<Arc<LogsTable>> {
        self.finder.registry.found(&self.named(table))
    }

    /// [`Namespace::find`], for a question: another that names the table
    /// waits for the one that looks for it ([`crate::home`]).
    async fn found_at_home(&self, table: &str) -> anyhow::Result<Option<Arc<LogsTable>>> {
        match self.me.upgrade().filter(|_| crate::home::is_away()) {
            Some(me) => {
                let table = table.to_string();
                crate::home::at_home(async move { me.find(&table).await }).await?
            }
            None => self.find(table).await,
        }
    }

    async fn find(&self, table: &str) -> anyhow::Result<Option<Arc<LogsTable>>> {
        #[cfg(test)]
        assert!(!crate::home::is_away(), "a table that others may wait for is looked for at home");
        let _finding = self.finding.lock().await;
        if let Some(table) = self.had(table) {
            return Ok(Some(table));
        }
        let registry = &self.finder.registry;
        let name = self.named(table);
        let made = match self.asked_for(&name).await {
            Ok(Some(made)) => made,
            Ok(None) => {
                registry.forget(&name);
                return Ok(None);
            }
            // The catalog cannot be asked: the table as it was last seen, if it ever was.
            Err(err) => match registry.seen(&name).filter(|_| siglake::catalog::away(&err)) {
                Some((metadata, shape)) => {
                    let made = self.made(&name, &metadata, |_| async move { Ok(Some(shape)) }).await?.context("a table of a known shape")?;
                    self.load_seen(&made, &name, err).await?;
                    made
                }
                None => return Err(err),
            },
        };
        registry.add_found(&name, made.clone());
        Ok(Some(made))
    }

    /// The table the catalog has under `name`.
    async fn asked_for(&self, name: &TableName) -> anyhow::Result<Option<Arc<LogsTable>>> {
        let Some(metadata) = self.finder.catalog.current(name).await? else { return Ok(None) };
        // Forgotten between the two asks: the catalog has no such table.
        let made = self.made(name, &metadata, |store| async move { siglake::iceberg::shape_kept(&store).await }).await?;
        // Not where tables are let go of: each may be found many times over.
        if let Some(made) = made.as_ref().filter(|_| self.finder.registry.kept().2 == 0) {
            eprintln!("found the {} table {name} at {}", made.shape(), siglake::catalog::location_of(&metadata).unwrap_or_default());
        }
        Ok(made)
    }

    /// The table `name` whose metadata is at `metadata`, of the shape `of`
    /// says it has. Nothing of it is read yet.
    async fn made<F: std::future::Future<Output = anyhow::Result<Option<Shape>>>>(&self, name: &TableName, metadata: &str, of: impl FnOnce(Store) -> F) -> anyhow::Result<Option<Arc<LogsTable>>> {
        let Finder { catalog, maker, .. } = self.finder.as_ref();
        let Some(location) = siglake::catalog::location_of(metadata) else { anyhow::bail!("the catalog names {metadata} for {name}, which is under no table's metadata/") };
        let store = maker.store_in(location, catalog, name)?;
        let Some(shape) = of(store.clone()).await? else { return Ok(None) };
        maker.make(store, shape).map(Some)
    }

    /// Read `table` as it was last seen, where the catalog did not answer
    /// but with `away`: which is what is said where that cannot be done
    /// either.
    async fn load_seen(&self, table: &LogsTable, name: &TableName, away: anyhow::Error) -> anyhow::Result<()> {
        let Some((metadata, _)) = self.finder.registry.seen(name) else { return Err(away) };
        match table.load_seen(&metadata).await {
            Ok(()) => Ok(()),
            Err(why) => {
                eprintln!("the table {name} cannot be read as it was last seen, at {metadata}: {why:#}");
                Err(away)
            }
        }
    }

    /// [`Namespace::load_seen`], for a question: at home, as
    /// [`Namespace::found_at_home`] looks for a table, since another that
    /// names the table waits for the one that reads it.
    async fn seen_at_home(&self, table: &Arc<LogsTable>, name: &str, away: anyhow::Error) -> anyhow::Result<()> {
        match self.me.upgrade().filter(|_| crate::home::is_away()) {
            Some(me) => {
                let (table, name) = (table.clone(), me.named(name));
                crate::home::at_home(async move { me.load_seen(&table, &name, away).await }).await?
            }
            None => self.load_seen(table, &self.named(name), away).await,
        }
    }
}

#[async_trait]
impl SchemaProvider for Namespace {
    /// The tables questions have named so far: the catalog is not listed.
    fn table_names(&self) -> Vec<String> {
        self.finder.registry.found_in(&self.name)
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        let table = match self.had(name) {
            Some(table) => Some(table),
            None => match self.found_at_home(name).await {
                Ok(table) => table,
                Err(err) => {
                    // Said in full, and still known for the catalog being
                    // away when it is that.
                    let said = format!("{}.{name}: {err:#}", self.name);
                    return Err(DataFusionError::External(match siglake::catalog::away(&err) {
                        true => Box::new(siglake::catalog::Away::said(said)),
                        false => said.into(),
                    }));
                }
            },
        };
        // The table is read before a plan is made with it, as the tables a
        // reader already has are before a question that names them is
        // planned. A plan made of a table not yet read takes its indexes to
        // hold the least an index holds, and reads the rows for what an
        // index would have answered: the questions that named a table
        // first, forty-eight at once of a reader just started, each scanned
        // its 500 million rows, and a reader given 8 GiB was killed within
        // four seconds. Read once, whoever asks first; the others wait.
        if let Some(table) = &table {
            // Other questions wait for the one that reads it ([`crate::home`]).
            let read = {
                let table = table.clone();
                crate::home::at_home(async move { table.load().await }).await.map_err(|gone| DataFusionError::External(Box::new(gone)))?
            };
            match read {
                // Away since the table was found.
                Err(DataFusionError::External(err)) if err.is::<siglake::catalog::Away>() => {
                    let read = self.seen_at_home(table, name, anyhow::Error::msg(err.to_string())).await;
                    read.map_err(|_| DataFusionError::External(err))?
                }
                read => read?,
            }
        }
        Ok(table.map(|table| table as Arc<dyn TableProvider>))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.had(name).is_some()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use siglake::iceberg::{Table, TableOptions};
    use siglake::sink::{SinkSpec, Store};

    use super::*;
    use crate::{Engine, Options, Unanswered, Within};

    #[test]
    fn a_catalog_that_cannot_be_reached_is_not_the_answering_failing() {
        let away = || DataFusionError::External(Box::new(siglake::catalog::Away::said("w.logs: connect to the catalog: refused")));
        assert!(matches!(Unanswered::of(away()), Unanswered::Away(_)));
        assert!(matches!(Unanswered::of(DataFusionError::Context("planning".into(), Box::new(away()))), Unanswered::Away(_)));
        assert!(matches!(Unanswered::of(DataFusionError::External("the store".into())), Unanswered::Failed(_)));
        assert_eq!(Unanswered::of(away()).to_string(), "External error: w.logs: connect to the catalog: refused");
        let refused = anyhow::Error::new(siglake::catalog::Away::said("refused")).context("w.logs");
        assert!(matches!(Unanswered::failed(refused), Unanswered::Away(_)));
        // A refusal of memory in DataFusion's own words, which list who holds the most, other askers' steps and what
        // each works on among them: one that did not come by the reader's pool is told in fixed words.
        let listed = "Additional allocation failed for ExternalSorter[2] with top memory consumers (across reservations) as:\n  GroupedHashAggregateStream[0] (max(payroll.salary))#3(can spill: true) consumed 3.0 MB, peak 3.0 MB.\nError: Failed to allocate additional 2.0 MB";
        for refused in [DataFusionError::ResourcesExhausted(listed.to_string()), DataFusionError::Context("sorting".into(), Box::new(DataFusionError::ResourcesExhausted(listed.to_string())))] {
            let why = Unanswered::of(refused);
            assert!(matches!(why, Unanswered::Memory(_)), "{why}");
            assert_eq!(why.to_string(), crate::held::NO_MORE);
        }
        // One in the reader's own words is told as it is.
        let own = Unanswered::of(DataFusionError::ResourcesExhausted("2 more bytes of memory were asked for ExternalSorter[2]".into()));
        assert!(matches!(own, Unanswered::Memory(_)) && own.to_string().contains("asked for ExternalSorter[2]"), "{own}");
        assert!(matches!(Unanswered::failed(anyhow::anyhow!("the store")), Unanswered::Failed(_)));
    }

    #[test]
    fn a_read_the_store_failed_is_told_apart_from_the_reader_failing() {
        let refused = || object_store::Error::Generic { store: "S3", source: "the request was refused".into() };
        // As the store's client hands it on, as Parquet's reader does, under
        // words of the reader's own, and as a failure of input and output.
        let handed_on = [
            DataFusionError::ObjectStore(Box::new(refused())),
            DataFusionError::ParquetError(Box::new(parquet::errors::ParquetError::External(Box::new(refused())))),
            DataFusionError::External(anyhow::Error::new(refused()).context("read the footer of data/a.parquet").into()),
            DataFusionError::Context("reading".into(), Box::new(DataFusionError::IoError(std::io::Error::other(refused())))),
        ];
        for err in handed_on {
            let said = err.to_string();
            assert!(matches!(Unanswered::of(err), Unanswered::Store(_)), "{said}");
        }
        assert!(matches!(Unanswered::failed(anyhow::Error::new(refused()).context("read the end of index/a.puffin")), Unanswered::Store(_)));
        assert!(matches!(Unanswered::of(DataFusionError::Internal("the reader".into())), Unanswered::Failed(_)));
        assert!(matches!(Unanswered::of(DataFusionError::IoError(std::io::Error::other("the disk"))), Unanswered::Failed(_)));
    }

    pub(crate) fn scratch(what: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("siglake-kept-{what}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// Make an empty table of `shape` under `dir`, kept in `catalog` as
    /// `name` when one is given. Returns where it is.
    pub(crate) async fn made(catalog: Option<&Arc<Catalog>>, dir: &std::path::Path, name: &str, shape: siglake::batch::Shape) -> String {
        let location = format!("file://{}", dir.join(name.replace('.', "/")).display());
        let spec: SinkSpec = location.parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap();
        let store = match catalog {
            Some(catalog) => store.in_catalog(catalog.clone(), TableName::parse(name).unwrap()),
            None => store,
        };
        Table::open_or_create(store, TableOptions { shape, ..TableOptions::default() }).await.unwrap();
        location
    }

    async fn count(engine: &Engine, table: &str) -> anyhow::Result<String> {
        engine.run(&format!("select count(*) as n from {table}")).await?.to_json()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_names_a_table_of_the_catalog_the_reader_was_not_told() {
        let dir = scratch("named");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        made(Some(&catalog), &dir, "acme.spans", siglake::batch::Shape::Traces).await;
        let told = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("mine".to_string(), told)], &Options::default(), Some(catalog.clone())).unwrap();
        assert_eq!(engine.tables().len(), 1);

        // The table it was told, and two it was told nothing of, one of
        // which has the columns of spans.
        assert!(count(&engine, "mine").await.unwrap().contains(r#""n":0"#));
        assert!(count(&engine, "acme.logs").await.unwrap().contains(r#""n":0"#));
        assert!(engine.run("select span_name from acme.spans").await.is_ok());
        assert!(engine.run("select span_name from acme.logs").await.is_err(), "logs have no span_name");
        let names: Vec<String> = engine.tables().into_iter().map(|(name, _)| name).collect();
        assert_eq!(names, ["mine", "acme.logs", "acme.spans"]);
        // Asked again, it is the table already found.
        count(&engine, "acme.spans").await.unwrap();
        assert_eq!(engine.tables().len(), 3);

        // A table is read when a question first names it, before any plan
        // is made with it: here the question is no more than framed.
        made(Some(&catalog), &dir, "acme.fresh", siglake::batch::Shape::Otel).await;
        engine.asked("select count(*) from acme.fresh where word_terms(body, 'failed')", None).await.unwrap();
        let fresh = engine.tables().into_iter().find(|(name, _)| name == "acme.fresh").expect("found").1;
        assert!(fresh.listed().is_some(), "a table found is read before it is planned with");
        assert_eq!(engine.tables().len(), 4);

        // A table the catalog has not, and one made after the reader began.
        let none = count(&engine, "acme.later").await.unwrap_err();
        assert!(format!("{none:#}").contains("later"), "{none:#}");
        made(Some(&catalog), &dir, "acme.later", siglake::batch::Shape::Metrics).await;
        assert!(count(&engine, "acme.later").await.unwrap().contains(r#""n":0"#));
        assert!(count(&engine, "other.logs").await.is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    async fn moved(engine: &Engine) -> Vec<bool> {
        Engine::moved(&engine.registry.all()).await.into_iter().map(|moved| moved.unwrap()).collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_tables_of_a_catalog_are_asked_after_together() {
        let dir = scratch("together");
        let catalog = Catalog::memory();
        for name in ["acme.logs", "acme.spans", "other.logs"] {
            made(Some(&catalog), &dir, name, siglake::batch::Shape::Otel).await;
        }
        let told = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("mine".to_string(), told)], &Options::default(), Some(catalog.clone())).unwrap();
        for name in ["mine", "acme.logs", "other.logs"] {
            count(&engine, name).await.unwrap();
        }
        // The one in no catalog says for itself when it is looked at;
        // those of the catalog are where they were, and are not.
        assert_eq!(moved(&engine).await, [true, false, false]);

        // One of them moves on, and one more is read.
        let name = TableName::parse("other.logs").unwrap();
        let at = catalog.current(&name).await.unwrap().unwrap();
        let next = format!("{}/v{}.metadata.json", at.rsplit_once('/').unwrap().0, siglake::catalog::version_of(&at).unwrap() + 1);
        assert!(catalog.swap(&name, Some(&at), &next).await.unwrap());
        count(&engine, "acme.spans").await.unwrap();
        assert_eq!(moved(&engine).await, [true, false, true, false]);

        // One the catalog has no longer says so itself.
        assert!(catalog.forget(&TableName::parse("acme.logs").unwrap()).await.unwrap());
        assert_eq!(moved(&engine).await, [true, true, true, false]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_reads_and_the_workspaces_it_reads_are_known_before_it_is_asked() {
        let dir = scratch("asked");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        made(Some(&catalog), &dir, "shop.traces", siglake::batch::Shape::Traces).await;
        let told = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("mine".to_string(), told)], &Options::default(), Some(catalog.clone())).unwrap();
        let asked = |sql: &str| engine.workspaces_asked(sql).unwrap();
        assert_eq!(asked("select count(*) from acme.logs"), ["acme"]);
        // A table named alone is one the reader was started with.
        assert_eq!(asked("select count(*) from mine"), ["default"]);
        // Wherever in the question a table is named, and a name the question gives itself is none.
        let all = "with recent as (select * from acme.logs) select count(*) from recent r join shop.traces t on r.trace_id = t.trace_id where exists (select 1 from mine)";
        assert_eq!(asked(all), ["acme", "default", "shop"]);
        assert_eq!(asked("select 1"), Vec::<String>::new());
        assert!(engine.workspaces_asked("select count(* from acme.logs").is_err());
        // Rows a function makes are of no workspace; a table named beside them is of its own,
        // and a name is a table's wherever it is not called.
        assert_eq!(asked("select count(*) from generate_series(1, 10)"), Vec::<String>::new());
        assert_eq!(asked("select count(*) from range(1, 10) made join acme.logs on true"), ["acme"]);
        assert_eq!(asked("select count(*) from generate_series(1, 10) made, mine"), ["default"]);
        assert_eq!(asked("select count(*) from generate_series(1, 10) made, generate_series"), ["default"]);
        assert_eq!(asked("select count(*) from acme.generate_series(1, 10)"), ["acme"]);
        assert_eq!(asked(r#"select count(*) from "Generate_Series"(1, 10)"#), ["default"]);
        // What a table's columns are is asked of its workspace too.
        assert_eq!(asked("describe acme.logs"), ["acme"]);
        assert_eq!(asked("describe select count(*) from shop.traces"), ["shop"]);
        // A question reads: nothing is made, changed or set by one.
        for sql in [
            "create table made as select 1",
            "create external table elsewhere stored as parquet location 'file:///tmp/elsewhere/'",
            "drop table mine",
            "insert into mine select * from mine",
            "set datafusion.execution.batch_size = 1",
        ] {
            assert!(engine.run(sql).await.is_err(), "{sql}");
        }
        assert!(count(&engine, "mine").await.unwrap().contains(r#""n":0"#));
        // Nor is what tables the reader has read said to whoever asks,
        // before any of them is read for a question or after.
        for sql in ["show tables", "show columns from mine", "show columns from acme.logs", "show create table mine", "show all", "show functions", "select * from information_schema.tables"] {
            let why = engine.run_within(sql, Within::default()).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
            assert!(matches!(why, Unanswered::Question(_)), "{sql}: {why}");
        }
        let columns = engine.run("describe select body, timestamp_ns from mine").await.unwrap();
        assert!(columns.to_json().unwrap().contains(r#""column_name":"body","data_type":"Utf8""#), "{}", columns.to_json().unwrap());
        // What a table's columns are is a question like another, of a
        // table the reader was told and of one it finds in the catalog.
        for table in ["mine", "acme.logs", "shop.traces"] {
            let columns = engine.run(&format!("describe {table}")).await.unwrap();
            assert_eq!(columns.columns, ["column_name", "data_type", "is_nullable"], "{table}");
            assert!(columns.rows() > 5 && columns.to_json().unwrap().contains(r#""column_name":"timestamp_ns""#), "{table}: {}", columns.to_json().unwrap());
            // A type is said as a question meets it, without what Parquet keeps inside a map.
            let said = columns.to_json().unwrap();
            assert!(said.contains(r#""column_name":"resource_attributes","data_type":"Map(Utf8, Utf8)""#), "{table}: {said}");
            assert!(said.contains(r#""column_name":"resource_attributes_int","data_type":"Map(Utf8, Int64)""#), "{table}: {said}");
            assert!(said.contains(r#""column_name":"trace_id","data_type":"FixedSizeBinary(16)","is_nullable":"YES""#), "{table}: {said}");
            assert!(!said.contains("PARQUET") && !said.contains("key_value"), "{table}: {said}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Questions that read a table of the default workspace, `logs` or
    /// `range`, each written so that the name is also called for rows
    /// somewhere, or is said in a way of its own.
    pub(crate) const READS_THE_DEFAULT_WORKSPACE: [&str; 9] = [
        // In a part of the statement that is read and never planned: a window no column is over, and a table's hint.
        r#"select * from "logs" window w as (order by (select 1 from logs(1)))"#,
        r#"select * from "range" with ((select 1 from range(1)))"#,
        // Beside the call, as a table of the same name.
        r#"select * from "range" a, range(1) b"#,
        "select count(*) from RANGE a, range(1) b",
        r#"select a.value from range(1) a where exists (select 1 from "range")"#,
        r#"with made as (select * from range(1)) select count(*) from made, "range""#,
        "select value from range(1) union all select timestamp_ns from range",
        r#"select (select count(*) from "range") as n from range(1)"#,
        // By the name of the schema a reader's own tables are in, said in full.
        r#"select count(*) from range(1) a, "datafusion"."default"."range" b"#,
    ];

    #[tokio::test(flavor = "multi_thread")]
    async fn a_name_called_for_rows_is_a_tables_wherever_the_question_names_it_as_one() {
        let dir = scratch("called");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        let logs = made(None, &dir, "plain.logs", siglake::batch::Shape::Otel).await;
        let range = made(None, &dir, "plain.range", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), logs), ("range".to_string(), range)], &Options::default(), Some(catalog.clone())).unwrap();
        let asked = |sql: &str| engine.workspaces_asked(sql).unwrap();
        let none = Vec::<String>::new();
        // Each is answered: DataFusion plans it, and reads the table for it.
        for sql in READS_THE_DEFAULT_WORKSPACE {
            engine.run(sql).await.unwrap_or_else(|err| panic!("{sql}: {err:#}"));
            // And its words name the default workspace.
            assert_eq!(asked(sql), ["default"], "{sql}");
        }
        // A name in quotes is a name of its own where its letters differ, and no function's.
        assert_eq!(asked(r#"select * from "Range"(1)"#), ["default"]);
        assert_eq!(asked(r#"select * from "range"(1)"#), ["default"]);
        assert_eq!(asked(r#"select * from "Logs" a, range(1) b"#), ["default"]);
        assert_eq!(asked(r#"select * from "Acme".logs, range(1)"#), ["Acme"]);
        assert_eq!(asked(r#"select * from "acme"."logs", range(1)"#), ["acme"]);
        // A name the reader has no function by is a table's, called or not.
        assert_eq!(asked("select * from logs(1)"), ["default"]);
        assert_eq!(asked("select * from nothing(1), range(1)"), ["default"]);
        // Where every mention is a call, it is of no workspace, though a table has the name;
        assert_eq!(asked("select * from range(1) a, range(2) b where exists (select 1 from range(3))"), none);
        // and so it is in the plan asked for, where it was taken for a table.
        assert_eq!(asked("explain select * from generate_series(1, 2)"), none);
        assert_eq!(asked("explain analyze select * from generate_series(1, 2)"), none);
        assert_eq!(asked("explain verbose select * from range(1) a, acme.logs"), ["acme"]);
        assert_eq!(asked("explain select * from generate_series(1, 2), logs"), ["default"]);
        assert_eq!(asked("explain select * from range(1), range"), ["default"]);
        assert_eq!(asked("describe select * from generate_series(1, 2)"), none);
        // A name the question gives itself is no table, as it was.
        assert_eq!(asked("with logs as (select 1 as one) select * from logs"), none);
        assert_eq!(asked("with range as (select 1 as one) select * from range"), none);
        assert_eq!(asked("with range as (select * from acme.logs) select * from range(1)"), ["acme"]);
        // A statement that is no question has no name that is a function's.
        assert_eq!(asked("copy (select * from range(1)) to 'file:///tmp/nowhere.csv'"), ["default"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A question's time is counted from before the reader does anything
    /// for it, and what passed before the question's own work began is
    /// said by itself: an asker waits for that as for the rest, and a time
    /// counted from after it said a millisecond of a question its asker
    /// had waited a third of a second for.
    #[tokio::test]
    async fn a_questions_time_is_counted_from_before_it_begins_and_says_what_beginning_took() {
        let dir = scratch("begins");
        let told = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("mine".to_string(), told)], &Options::default(), None).unwrap();
        let sql = "select count(*) from mine";
        // The table's version is read by the first question, and by no other.
        let first = engine.run(sql).await.unwrap().stats;
        assert!(first["begin_ms"].as_f64().is_some_and(|begin| begin < 200.0), "{first}");
        *engine.slow_to_begin.lock().unwrap() = Some(std::time::Duration::from_millis(200));
        // By both roads: an answer given whole, and one given a batch at a time.
        let whole = engine.run(sql).await.unwrap().stats;
        let mut rows = engine.rows_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{why}"));
        while rows.next().await.is_some() {}
        for stats in [whole, rows.stats(&engine)] {
            let ms = |key: &str| stats[key].as_f64().unwrap_or_else(|| panic!("no {key} in {stats}"));
            assert!(ms("begin_ms") >= 200.0, "{stats}");
            // The question's time and the time to its plan hold it; the reading of the tables' versions does not.
            assert!(ms("elapsed_ms") >= ms("plan_ms") && ms("plan_ms") + 1e-6 >= ms("begin_ms") + ms("load_ms"), "{stats}");
            assert!(ms("load_ms") < 200.0, "{stats}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_answers_stats_are_of_the_tables_its_plan_scanned_and_the_readers_own_sums_for_every_workspace() {
        use std::sync::atomic::Ordering::Relaxed;
        let dir = scratch("stats");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        made(Some(&catalog), &dir, "other.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[], &Options::default(), Some(catalog.clone())).unwrap();
        let within = |of: &[&str]| Within { workspaces: Some(of.iter().map(|workspace| workspace.to_string()).collect()), ..Within::default() };
        // The reader has read both tables.
        for sql in ["select count(*) from acme.logs", "select count(*) from other.logs"] {
            engine.run(sql).await.unwrap();
        }
        let table = |name: &str| engine.tables().into_iter().find(|(named, _)| named == name).unwrap().1;
        let (acme, other) = (table("acme.logs"), table("other.logs"));
        // While a question of acme's is under way, another asker's is counted: of acme's table and of the other's,
        // and what that asker's plan was planned to read of them.
        let meanwhile = |sql: &'static str, within: Within| {
            let (engine, acme, other) = (&engine, &acme, &other);
            async move {
                let rows = engine.rows_within(sql, within).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
                acme.work.files_asked.fetch_add(3, Relaxed);
                other.work.files_asked.fetch_add(7, Relaxed);
                other.work.rows_to_read.fetch_add(70, Relaxed);
                acme.work.files_to_read.fetch_add(5, Relaxed);
                rows.stats(engine)
            }
        };
        let readers_own = ["gets", "bytes", "get_wait_us", "body_wait_us", "longest_body_gap_ms"];
        // A token for acme alone: what was read of acme's table, nothing that names another, and none of the reader's own sums.
        for sql in ["select body from acme.logs", "select count(*) from acme.logs a join acme.logs b on a.body = b.body", "select count(*) from generate_series(1, 3)"] {
            let stats = meanwhile(sql, within(&["acme"])).await;
            let said = stats.as_object().unwrap();
            assert!(!said.keys().any(|key| key.contains("other")) && !stats.to_string().contains("other"), "{sql}: {stats}");
            assert!(readers_own.iter().all(|key| !said.contains_key(*key)) && !said.keys().any(|key| key.starts_with("longest_")), "{sql}: {stats}");
            assert_eq!(stats["left_out"], crate::STATS_LEFT_OUT, "{sql}: {stats}");
            assert!(said.contains_key("elapsed_ms") && said.contains_key("plan_ms") && stats["file_list"].is_boolean() == sql.contains("acme.logs"), "{sql}: {stats}");
            match sql.contains("acme.logs") {
                true => assert_eq!(stats["acme.logs.files_asked"], 3, "{sql}: {stats}"),
                false => assert!(!said.keys().any(|key| key.contains("acme")), "{sql}: {stats}"),
            }
        }
        // A token for every workspace, and no tokens at all: the reader's own sums as before, and of tables those the plan scanned.
        for whole in [within(&["*"]), within(&["acme", "*"]), Within::default()] {
            let stats = meanwhile("select body from acme.logs", whole.clone()).await;
            let said = stats.as_object().unwrap();
            assert!(readers_own.iter().all(|key| said.contains_key(*key)) && !said.contains_key("left_out"), "{whole:?}: {stats}");
            assert_eq!(stats["acme.logs.files_asked"], 3, "{whole:?}: {stats}");
            assert!(!said.keys().any(|key| key.contains("other")), "{whole:?}: {stats}");
            let both = meanwhile("select count(*) from acme.logs a join other.logs b on a.body = b.body", whole).await;
            assert_eq!((&both["acme.logs.files_asked"], &both["other.logs.files_asked"]), (&serde_json::json!(3), &serde_json::json!(7)), "{both}");
            // What a plan was planned to read is the question's own count: the other asker's seventy rows and
            // five files are in no key of this one's.
            let alone = engine.run_within("select count(*) from acme.logs a join other.logs b on a.body = b.body", Within::default()).await.unwrap().stats;
            for key in ["acme.logs.files_to_read", "acme.logs.rows_to_read", "other.logs.files_to_read", "other.logs.rows_to_read"] {
                assert_eq!(both[key], alone[key], "{key}: {both} {alone}");
            }
        }
        // An answer given whole has its stats made by another way than one given as its rows come: the same
        // of it. Nothing is counted of a table meanwhile here, and what says that its plan's tables are known
        // is the file list, which is said of the tables scanned and left out when there are none.
        let whole = engine.run_within("select body from acme.logs", within(&["acme"])).await.unwrap().stats;
        assert!(whole["file_list"].is_boolean() && !whole.to_string().contains("other"), "{whole}");
        assert!(readers_own.iter().all(|key| whole.get(*key).is_none()), "{whole}");
        assert_eq!(whole["left_out"], crate::STATS_LEFT_OUT, "{whole}");
        let whole = engine.run("select count(*) from acme.logs a join other.logs b on a.body = b.body").await.unwrap().stats;
        assert!(whole["file_list"].is_boolean() && whole.get("gets").is_some() && whole.get("left_out").is_none(), "{whole}");
        // A reader of one table says that table's figures by their names alone, as it did.
        let logs = made(None, &dir, "plain.logs", siglake::batch::Shape::Otel).await;
        let one = Engine::with_catalog(&[("logs".to_string(), logs)], &Options::default(), None).unwrap();
        let rows = one.rows_within("select body from logs", Within::default()).await.unwrap();
        one.tables()[0].1.work.files_asked.fetch_add(5, Relaxed);
        let stats = rows.stats(&one);
        assert_eq!(stats["files_asked"], 5, "{stats}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn names_asked_of_and_not_there_are_not_remembered_for_ever() {
        let dir = scratch("names");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[], &Options::default(), Some(catalog.clone())).unwrap();
        engine.run("select count(*) from acme.logs").await.unwrap();
        let names = || engine.ctx.catalog("datafusion").expect("the reader's catalog").schema_names();
        // Any name can be asked of, and none of these has a table.
        for n in 0..700 {
            let sql = format!("select count(*) from nowhere{n}.logs");
            let why = engine.run_within(&sql, Within::default()).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
            assert!(matches!(why, Unanswered::Table(_)), "{sql}: {why}");
        }
        let remembered = names();
        assert!(remembered.len() <= UNFOUND + 2, "{} names are remembered", remembered.len());
        // The one that has a table is, with its table.
        assert!(remembered.iter().any(|name| name == "acme"), "{remembered:?}");
        assert_eq!(engine.tables().into_iter().map(|(name, _)| name).collect::<Vec<_>>(), ["acme.logs"]);
        engine.run("select count(*) from acme.logs").await.unwrap();
        assert_eq!(engine.tables().len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A table of log records kept in `catalog` as `name`, and the hand of
    /// its writer.
    async fn written(catalog: &Arc<Catalog>, dir: &std::path::Path, name: &str) -> (Store, Table) {
        let spec: SinkSpec = format!("file://{}", dir.join(name.replace('.', "/")).display()).parse().unwrap();
        let store = Store::open(&spec, "us-west-2").unwrap().unwrap().in_catalog(catalog.clone(), TableName::parse(name).unwrap());
        let table = Table::open_or_create(store.clone(), TableOptions { shape: siglake::batch::Shape::Otel, ..TableOptions::default() }).await.unwrap();
        (store, table)
    }

    /// `rows` more of them, in a file of their own.
    async fn write(to: &mut (Store, Table), file: &str, rows: usize) {
        let how = siglake::parquet_out::ParquetOptions::default();
        crate::short::tests::put_as(&to.0, &mut to.1, file, &crate::short::tests::records(0, rows, "x"), siglake::batch::Shape::Otel, false, &how).await;
    }

    /// The names of the tables `engine` has once every question that has
    /// ended has been cleared up after.
    async fn has(engine: &Engine) -> Vec<String> {
        while !engine.settling.idle() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        engine.registry.all().iter().map(|kept| kept.name.clone()).collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_let_go_of_is_read_at_its_newest_version_when_it_is_asked_about_again() {
        let dir = scratch("let-go");
        let catalog = Catalog::memory();
        let mut one = written(&catalog, &dir, "one.logs").await;
        made(Some(&catalog), &dir, "two.logs", siglake::batch::Shape::Otel).await;
        write(&mut one, "first", 3).await;
        let reader = |tables_kept: usize| Engine::with_catalog(&[], &Options { tables_kept, ..Options::default() }, Some(catalog.clone())).unwrap();
        let (engine, keeps_all) = (reader(1), reader(0));
        for engine in [&engine, &keeps_all] {
            assert!(count(engine, "one.logs").await.unwrap().contains(r#""n":3"#));
            assert_eq!(has(engine).await, ["one.logs"]);
        }
        // Neither looks for newer versions, and the writer goes on. The reader that keeps one table is asked about another.
        write(&mut one, "second", 2).await;
        for engine in [&engine, &keeps_all] {
            assert!(count(engine, "two.logs").await.unwrap().contains(r#""n":0"#));
        }
        assert_eq!(has(&engine).await, ["two.logs"]);
        assert_eq!(engine.tables_kept(), (1, 1, 1));
        // Asked about again it is read as it is now, by its first question, and as it is after one more commit;
        assert!(count(&engine, "one.logs").await.unwrap().contains(r#""n":5"#));
        assert_eq!(has(&engine).await, ["one.logs"]);
        write(&mut one, "third", 4).await;
        count(&engine, "two.logs").await.unwrap();
        assert_eq!(has(&engine).await, ["two.logs"]);
        let answer = engine.run("select count(*) as n, max(length(body)) as l from one.logs").await.unwrap();
        assert!(answer.to_json().unwrap().contains(r#""n":9"#), "{}", answer.to_json().unwrap());
        // where the reader that kept it, and does not look, answers from the version it had.
        assert_eq!((has(&keeps_all).await.len(), keeps_all.tables_kept()), (2, (0, 2, 0)));
        assert!(count(&keeps_all, "one.logs").await.unwrap().contains(r#""n":3"#));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A reader answers for every table it has read while the catalog cannot
    /// be asked, those it let go of too: from the last version it saw. One
    /// it never read it cannot find, and the catalog's word that a table is
    /// gone counts when it is there to give it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_let_go_of_is_answered_for_while_the_catalog_is_away() {
        let dir = scratch("let-go-away");
        let catalog = Catalog::memory();
        let mut one = written(&catalog, &dir, "one.logs").await;
        write(&mut one, "first", 3).await;
        for name in ["two.logs", "three.logs", "never.logs"] {
            made(Some(&catalog), &dir, name, siglake::batch::Shape::Otel).await;
        }
        for (tables_kept, file_list) in [(1, true), (2, true), (1, false)] {
            let engine = Engine::with_catalog(&[], &Options { tables_kept, file_list, ..Options::default() }, Some(catalog.clone())).unwrap();
            for name in ["one.logs", "two.logs", "three.logs"] {
                count(&engine, name).await.unwrap();
                assert!(has(&engine).await.len() <= tables_kept);
            }
            assert!(!has(&engine).await.contains(&"one.logs".to_string()));
            catalog.go_away(true);
            for _ in 0..2 {
                for (name, rows) in [("one.logs", 3), ("two.logs", 0), ("three.logs", 0)] {
                    let answer = count(&engine, name).await.unwrap_or_else(|why| panic!("{name} with {tables_kept} kept: {why}"));
                    assert!(answer.contains(&format!(r#""n":{rows}"#)), "{name}: {answer}");
                    assert!(has(&engine).await.len() <= tables_kept);
                }
            }
            assert!(matches!(engine.run_within("select count(*) from never.logs", Within::default()).await, Err(Unanswered::Away(_))));
            catalog.go_away(false);
            assert!(count(&engine, "never.logs").await.unwrap().contains(r#""n":0"#));
        }
        // Away between the finding of one that was let go of and the reading of it.
        let engine = Engine::with_catalog(&[], &Options { tables_kept: 1, ..Options::default() }, Some(catalog.clone())).unwrap();
        for name in ["one.logs", "two.logs"] {
            count(&engine, name).await.unwrap();
        }
        assert_eq!(has(&engine).await, ["two.logs"]);
        let finder = Arc::new(Finder { catalog: catalog.clone(), maker: engine.maker.clone(), registry: engine.registry.clone() });
        let namespace = Arc::new_cyclic(|me| Namespace { me: me.clone(), name: "one".to_string(), finder, finding: tokio::sync::Mutex::new(()) });
        let found = namespace.find("logs").await.unwrap().unwrap();
        assert!(found.snapshot().is_none());
        catalog.go_away(true);
        assert!(namespace.table("logs").await.unwrap().is_some());
        assert_eq!(found.snapshot().map(|(_, rows, _)| rows), Some(3));
        catalog.go_away(false);
        // Back, it is asked again: a table has moved on, and one is gone.
        let engine = Engine::with_catalog(&[], &Options { tables_kept: 1, ..Options::default() }, Some(catalog.clone())).unwrap();
        for name in ["one.logs", "two.logs", "three.logs"] {
            count(&engine, name).await.unwrap();
        }
        write(&mut one, "second", 2).await;
        catalog.go_away(true);
        assert!(count(&engine, "one.logs").await.unwrap().contains(r#""n":3"#));
        count(&engine, "three.logs").await.unwrap();
        has(&engine).await;
        catalog.go_away(false);
        assert!(count(&engine, "one.logs").await.unwrap().contains(r#""n":5"#));
        catalog.forget(&TableName::parse("two.logs").unwrap()).await.unwrap();
        let gone = |why| matches!(why, Err(Unanswered::Table(_)));
        assert!(gone(engine.run_within("select count(*) from two.logs", Within::default()).await));
        catalog.go_away(true);
        assert!(matches!(engine.run_within("select count(*) from two.logs", Within::default()).await, Err(Unanswered::Away(_))));
        catalog.go_away(false);
        // There, and naming a version that the store has lost: that is what is wrong, and no older version is answered from.
        count(&engine, "three.logs").await.unwrap();
        assert_eq!(has(&engine).await, ["three.logs"]);
        write(&mut one, "third", 2).await;
        let newest = catalog.current(&TableName::parse("one.logs").unwrap()).await.unwrap().unwrap();
        std::fs::remove_file(newest.strip_prefix("file://").unwrap()).unwrap();
        assert!(count(&engine, "one.logs").await.unwrap_err().to_string().contains("which is not in the store"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What the process keeps of a table's gathered manifests goes with the
    /// table when it is let go of, and is read again by the next question
    /// that names it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_let_go_of_leaves_nothing_kept_of_its_gathered_manifests() {
        let dir = scratch("let-go-gathered");
        let catalog = Catalog::memory();
        let mut one = written(&catalog, &dir, "one.logs").await;
        write(&mut one, "first", 3).await;
        write(&mut one, "second", 3).await;
        let sources = one.1.manifests().to_vec();
        one.1.regather(&sources, 10, &|_| false).await.unwrap().unwrap();
        // What the writer read of them is not the reader's.
        let gathered: Vec<String> = one.1.manifests().iter().map(|manifest| manifest.path.clone()).collect();
        siglake::iceberg::forget_gathered_at(gathered.iter().map(String::as_str), |_| false);
        let kept = || siglake::iceberg::gathered_kept(&one.0);
        assert_eq!(kept(), (0, 0));
        made(Some(&catalog), &dir, "two.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[], &Options { tables_kept: 1, ..Options::default() }, Some(catalog.clone())).unwrap();
        assert!(count(&engine, "one.logs").await.unwrap().contains(r#""n":6"#));
        assert_eq!((has(&engine).await, kept()), (vec!["one.logs".to_string()], (1, 2)));
        count(&engine, "two.logs").await.unwrap();
        assert_eq!((has(&engine).await, kept()), (vec!["two.logs".to_string()], (0, 0)));
        assert!(count(&engine, "one.logs").await.unwrap().contains(r#""n":6"#));
        assert_eq!((has(&engine).await, kept()), (vec!["one.logs".to_string()], (1, 2)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A table let go of, asked about while the catalog is away, whose
    /// version last seen the store has lost: the asker is told the catalog
    /// is away, and asks again once it is back.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_let_go_of_that_cannot_be_read_as_last_seen_is_told_as_the_catalog_away() {
        let dir = scratch("let-go-lost");
        let catalog = Catalog::memory();
        let mut one = written(&catalog, &dir, "one.logs").await;
        write(&mut one, "first", 3).await;
        made(Some(&catalog), &dir, "two.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[], &Options { tables_kept: 1, file_list: false, ..Options::default() }, Some(catalog.clone())).unwrap();
        count(&engine, "one.logs").await.unwrap();
        count(&engine, "two.logs").await.unwrap();
        assert_eq!(has(&engine).await, ["two.logs"]);
        let seen = catalog.current(&TableName::parse("one.logs").unwrap()).await.unwrap().unwrap();
        std::fs::remove_file(seen.strip_prefix("file://").unwrap()).unwrap();
        catalog.go_away(true);
        let why = engine.run_within("select count(*) from one.logs", Within::default()).await.err().expect("answered");
        assert!(matches!(why, Unanswered::Away(_)), "{why:?}");
        catalog.go_away(false);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A table read as it was last seen, while the catalog is away, is held
    /// as one read as the catalog names it: its indexes are told where the
    /// directories of its files' indexes lie, and the versions kept for
    /// parts of questions know it is the one the reader answers from.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_read_as_it_was_last_seen_is_held_as_one_the_catalog_names() {
        let dir = scratch("let-go-held");
        let catalog = Catalog::memory();
        let mut one = written(&catalog, &dir, "one.logs").await;
        write(&mut one, "first", 3).await;
        write(&mut one, "second", 3).await;
        made(Some(&catalog), &dir, "two.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[], &Options { tables_kept: 1, ..Options::default() }, Some(catalog.clone())).unwrap();
        let held = |engine: &Engine| {
            let table = engine.registry.all().into_iter().find(|kept| kept.name == "one.logs").expect("one.logs").table.clone();
            (table.indexes.tails_told(), table.told_held(), table.snapshot().map(|(version, rows, _)| (version, rows)))
        };
        count(&engine, "one.logs").await.unwrap();
        assert_eq!(has(&engine).await, ["one.logs"]);
        let named = held(&engine);
        assert!(named.0 .0 > 0 && named.1.is_some() && named.2.map(|(version, _)| version) == named.1, "{named:?}");
        count(&engine, "two.logs").await.unwrap();
        assert_eq!(has(&engine).await, ["two.logs"]);
        catalog.go_away(true);
        assert!(count(&engine, "one.logs").await.unwrap().contains(r#""n":6"#));
        assert_eq!(has(&engine).await, ["one.logs"]);
        assert_eq!(held(&engine), named);
        catalog.go_away(false);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_tables_let_go_of_are_those_asked_about_longest_ago_and_none_a_question_holds() {
        let dir = scratch("let-go-order");
        let catalog = Catalog::memory();
        let names: Vec<String> = (0..12).map(|n| format!("w{n}.logs")).collect();
        for name in &names[1..] {
            made(Some(&catalog), &dir, name, siglake::batch::Shape::Otel).await;
        }
        write(&mut written(&catalog, &dir, "w0.logs").await, "only", 3_000).await;
        let told = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("mine".to_string(), told)], &Options { tables_kept: 3, target_partitions: 2, ..Options::default() }, Some(catalog.clone())).unwrap();
        // A question of the first is begun, and its rows not read yet.
        let mut rows = engine.rows_within("select body from w0.logs", Within::default()).await.unwrap();
        let store = engine.tables().into_iter().find(|(name, _)| name == "w0.logs").unwrap().1.url().clone();
        let registered = || engine.ctx.runtime_env().object_store(&store).is_ok();
        for name in &names[1..5] {
            count(&engine, name).await.unwrap();
        }
        // It is held, whatever was asked about since, and the ones asked about last beside it. The one the reader was
        // started with is no such table, and stays though nobody asked about it.
        assert_eq!(has(&engine).await, ["mine", "w0.logs", "w3.logs", "w4.logs"]);
        // A table asked about again is one asked about lately.
        count(&engine, "w3.logs").await.unwrap();
        count(&engine, "w5.logs").await.unwrap();
        assert_eq!(has(&engine).await, ["mine", "w0.logs", "w3.logs", "w5.logs"]);
        let mut read = 0;
        while let Some(batch) = rows.next().await {
            read += batch.unwrap_or_else(|why| panic!("{why}")).num_rows();
        }
        assert_eq!(read, 3_000);
        assert!(registered());
        // Its question over, it goes as any other does, and its store's place with it.
        drop(rows);
        count(&engine, "w6.logs").await.unwrap();
        assert_eq!(has(&engine).await, ["mine", "w3.logs", "w5.logs", "w6.logs"]);
        assert!(!registered());
        // One question may hold more than are kept, and once it has ended there are as many as are.
        let all: Vec<String> = names[1..].iter().map(|name| format!("select count(*) from {name}")).collect();
        engine.run(&all.join(" union all ")).await.unwrap();
        assert_eq!(has(&engine).await.len(), 4);
        // Asked about by many at once, each is answered and no more are kept.
        let engine = Arc::new(engine);
        let asked = futures::future::join_all((0..240).map(|n| {
            let (engine, name) = (engine.clone(), names[(n * 7) % 12].clone());
            tokio::spawn(async move { (name.clone(), count(&engine, &name).await.unwrap_or_else(|why| panic!("{name}: {why:#}"))) })
        }));
        for asked in asked.await {
            let (name, said) = asked.unwrap();
            assert!(said.contains(if name == "w0.logs" { r#""n":3000"# } else { r#""n":0"# }), "{name}: {said}");
        }
        // (Whoever ended last may have been cleared up after before the one beside it had let go.)
        count(&engine, "mine").await.unwrap();
        assert_eq!(has(&engine).await.len(), 4);
        let (most, found, let_go) = engine.tables_kept();
        assert!((most, found) == (3, 3) && let_go > 12, "{let_go}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What a question left to be done may have something of a table when
    /// the table is let go of, as the packing of a footer has: it is freed
    /// all the same, with its store's place, and not when a question that
    /// is asked after that has ended.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_let_go_of_is_freed_though_what_a_question_left_to_be_done_has_something_of_it() {
        let dir = scratch("let-go-freed");
        let catalog = Catalog::memory();
        write(&mut written(&catalog, &dir, "one.logs").await, "only", 3).await;
        made(Some(&catalog), &dir, "two.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[], &Options { tables_kept: 1, ..Options::default() }, Some(catalog.clone())).unwrap();
        count(&engine, "one.logs").await.unwrap();
        let (one, store, left) = {
            let one = engine.registry.all()[0].table.clone();
            (Arc::downgrade(&one), one.url().clone(), one.footers.clone())
        };
        // A question of it ends with that left: it is to be measured again when the next one ends, which is when
        // it is let go of, for the table itself no question holds then.
        assert!(count(&engine, "one.logs").await.unwrap().contains(r#""n":3"#));
        assert_eq!(has(&engine).await, ["one.logs"]);
        assert_eq!(engine.registry.touched.lock().unwrap().len(), 1);
        let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while one.strong_count() > 1 {
            assert!(
                std::time::Instant::now() < until,
                "twenty seconds after its question {} still hold the table beside the registry, and its indexes, footers and packs are held by {:?}",
                one.strong_count() - 1,
                one.upgrade().map(|it| [Arc::strong_count(&it.indexes), Arc::strong_count(&it.footers), Arc::strong_count(&it.packs)])
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        count(&engine, "two.logs").await.unwrap();
        assert_eq!(has(&engine).await, ["two.logs"]);
        assert_eq!((one.strong_count(), engine.ctx.runtime_env().object_store(&store).is_ok()), (0, false));
        drop(left);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What a question does goes by the tables it reads and not by how many
    /// the reader has: it goes through none but its own from its beginning
    /// to its answer, whatever it is, and its figures are the same.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_goes_through_no_table_but_its_own() {
        let dir = scratch("own-tables");
        let catalog = Catalog::memory();
        write(&mut written(&catalog, &dir, "one.logs").await, "only", 300).await;
        let names: Vec<String> = (0..9).map(|n| format!("w{n}.logs")).collect();
        for name in &names {
            write(&mut written(&catalog, &dir, name).await, "only", 20).await;
        }
        let questions = [
            "select 1 as n",
            "select count(*) as n from one.logs",
            "select service_name, count(*) as n from one.logs group by 1 order by 1",
            "select date_trunc('minute', timestamp) as m, count(*) as n from one.logs group by 1 order by 1",
            "select body from one.logs where service_name = 'svc-1' order by timestamp desc limit 3",
            "select body from one.logs where word_terms(body, '000007')",
        ];
        // (Of a question's figures, those that are no times: what was counted, but for how many reads took longer
        // than each of so many milliseconds, which goes by the clock as the times do.)
        let slow: Vec<String> = crate::store::SLOW_MS.iter().flat_map(|limit| [format!("gets_over_{limit}ms"), format!("bodies_over_{limit}ms")]).collect();
        let counted = |answer: &crate::Answer| -> BTreeMap<String, u64> {
            let own = |key: &str| key.strip_prefix("one.logs.").unwrap_or(key).to_string();
            answer.stats.as_object().unwrap().iter().filter(|(key, _)| !key.ends_with("_us") && !key.ends_with("_ms") && !slow.contains(key)).filter_map(|(key, value)| Some((own(key), value.as_u64()?))).collect()
        };
        let mut answers: Vec<Vec<(serde_json::Value, BTreeMap<String, u64>)>> = Vec::new();
        for others in [0, names.len()] {
            // It sends no read again for being slow, as a reader does unless told: whether it does goes by the
            // clock, and the second is one read more among those counted.
            let engine = Engine::with_catalog(&[], &Options { target_partitions: 2, second_request_ms: 0, ..Options::default() }, Some(catalog.clone())).unwrap();
            for name in &names[..others] {
                count(&engine, name).await.unwrap();
            }
            count(&engine, "one.logs").await.unwrap();
            assert_eq!(has(&engine).await.len(), others + 1);
            // What clears up after a question does, on a thread nobody waits for.
            let _held = engine.settling.before.closed();
            let through = engine.registry.gone_through.load(Relaxed);
            let mut of = Vec::new();
            for sql in questions {
                let answer = engine.run(sql).await.unwrap();
                let rows: serde_json::Value = serde_json::from_str(&answer.to_json().unwrap()).unwrap();
                of.push((rows["rows"].clone(), counted(&answer)));
                let mut rows = engine.rows_within(sql, Within::default()).await.unwrap();
                while let Some(batch) = rows.next().await {
                    batch.unwrap_or_else(|why| panic!("{why}"));
                }
                assert_eq!(engine.registry.gone_through.load(Relaxed), through, "{sql}");
            }
            // And the reader's own page still says of every table what was counted on it.
            let totals = engine.totals();
            assert_eq!(totals["tables"].as_object().unwrap().len(), others + 1);
            assert_eq!(totals["tables"]["one.logs"]["snapshot"]["rows"], 300);
            assert!(names[..others].iter().all(|name| totals["tables"][name]["snapshot"]["rows"] == 20 && totals["tables"][name]["scans"] == 1), "{totals}");
            answers.push(of);
        }
        for ((sql, alone), beside) in questions.iter().zip(&answers[0]).zip(&answers[1]) {
            assert_eq!(alone, beside, "{sql}");
        }
        assert_eq!(answers[1][4].1["files_in_range"], 1, "{:?}", answers[1][4]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What is kept of dictionary blocks is the reader's allowance and not
    /// each table's: asked about one table after another it holds no more.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_tables_keep_their_dictionary_blocks_within_one_allowance() {
        let dir = scratch("dictionaries");
        let catalog = Catalog::memory();
        let names: Vec<String> = (0..6).map(|n| format!("w{n}.logs")).collect();
        for name in &names {
            write(&mut written(&catalog, &dir, name).await, "only", 300).await;
        }
        let reader = |dictionary_cache_bytes: usize| Engine::with_catalog(&[], &Options { dictionary_cache_bytes, ..Options::default() }, Some(catalog.clone())).unwrap();
        // A word few rows hold, which only a dictionary block tells of; asked twice, the block is had from memory.
        let kept = async |engine: &Engine, name: &str| {
            let answer = engine.run(&format!("select body from {name} where word_terms(body, '000007')")).await.unwrap();
            assert_eq!(answer.rows(), 1);
            answer.stats.as_object().unwrap().iter().find(|(key, _)| key.ends_with("dictionary_blocks_kept")).map_or(0, |(_, n)| n.as_u64().unwrap())
        };
        let held = |engine: &Engine| engine.tables()[0].1.indexes.kept();
        let engine = reader(256 << 20);
        assert_eq!((kept(&engine, &names[0]).await, kept(&engine, &names[0]).await), (0, 1));
        let (blocks, bytes) = held(&engine);
        assert!(blocks == 1 && bytes > 0);
        // Room for two tables' and a half: of six, the last asked about are kept and the first is read again.
        let engine = reader(bytes * 5 / 2);
        for name in &names {
            assert_eq!((kept(&engine, name).await, kept(&engine, name).await), (0, 1), "{name}");
        }
        let (blocks, held) = held(&engine);
        assert!(blocks == 2 && held <= bytes * 5 / 2, "{blocks} blocks of {held} bytes");
        assert_eq!((kept(&engine, &names[5]).await, kept(&engine, &names[0]).await), (1, 0));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The blocks kept of a table that was let go of are found again when it
    /// is: they are of its files, which are what they were.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_let_go_of_finds_its_dictionary_blocks_again() {
        let dir = scratch("dictionaries-again");
        let catalog = Catalog::memory();
        let names = ["one.logs", "two.logs"];
        for name in names {
            write(&mut written(&catalog, &dir, name).await, "only", 300).await;
        }
        let engine = Engine::with_catalog(&[], &Options { tables_kept: 1, ..Options::default() }, Some(catalog.clone())).unwrap();
        let mut from_memory = Vec::new();
        for name in [names, names].concat() {
            let answer = engine.run(&format!("select body from {name} where word_terms(body, '000007')")).await.unwrap();
            assert_eq!(answer.rows(), 1);
            assert_eq!(has(&engine).await, [name]);
            from_memory.push(answer.stats.as_object().unwrap().iter().find(|(key, _)| key.ends_with("dictionary_blocks_kept")).map_or(0, |(_, n)| n.as_u64().unwrap()));
        }
        // The same names of files are in both tables: a block is found for the table it is of.
        assert_eq!(from_memory, [0, 0, 1, 1]);
        assert_eq!(engine.tables()[0].1.indexes.kept().0, 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What a question leaves is cleared up after by a look at the tables it
    /// named and at no other, in a reader that keeps nothing between
    /// questions as well: there each question begins with it, and its asker
    /// waits.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_is_cleared_up_after_without_a_look_at_every_table() {
        let dir = scratch("one-of-many");
        let catalog = Catalog::memory();
        let names: Vec<String> = (0..12).map(|n| format!("w{n}.logs")).collect();
        for name in &names {
            write(&mut written(&catalog, &dir, name).await, "only", 50).await;
        }
        let nothing = Options { keep_data: false, metadata_cache_bytes: 0, ..Options::default() };
        for options in [Options::default(), nothing.clone(), Options { keep_data: true, ..nothing.clone() }, Options { metadata_cache_bytes: 500 << 20, ..nothing }] {
            let keeps_none = options.metadata_cache_bytes == 0;
            let engine = Engine::with_catalog(&[], &options, Some(catalog.clone())).unwrap();
            let ask = async |name: &str| assert_eq!(engine.run(&format!("select max(body) from {name} where word_terms(body, '000007')")).await.unwrap().rows(), 1);
            for name in &names {
                ask(name).await;
            }
            assert_eq!(has(&engine).await.len(), names.len());
            let through = engine.registry.gone_through.load(Relaxed);
            for _ in 0..3 {
                ask(&names[4]).await;
                engine.run("select 1").await.unwrap();
            }
            while !engine.settling.idle() {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            assert_eq!(engine.registry.gone_through.load(Relaxed), through, "keep_data {} and {} bytes", options.keep_data, options.metadata_cache_bytes);
            // And what it keeps is what it was told to, of every table. A footer asked for ahead of the
            // scan that wants it may land when its question has ended, and is held until the next one has.
            let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
            for (name, table) in engine.tables() {
                while (table.footers.held().0 + table.indexes.held().0 == 0) != keeps_none {
                    assert!(keeps_none && std::time::Instant::now() < until, "{name}");
                    engine.run("select 1").await.unwrap();
                    has(&engine).await;
                }
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Nor is a table measured again for a question that named another: one
    /// the reader was started with no more than one found in the catalog.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_nothing_holds_is_measured_once_after_a_question() {
        let dir = scratch("measured-once");
        let catalog = Catalog::memory();
        let mut given = Vec::new();
        for name in ["one.logs", "two.logs"] {
            write(&mut written(&catalog, &dir, name).await, "only", 50).await;
            given.push((name.replace('.', "_"), format!("file://{}", dir.join(name.replace('.', "/")).display())));
        }
        for (tables, catalog, names) in [(&[][..], Some(catalog.clone()), ["one.logs", "two.logs"]), (&given[..], None, ["one_logs", "two_logs"])] {
            let engine = Engine::with_catalog(tables, &Options::default(), catalog).unwrap();
            for name in names {
                assert_eq!(engine.run(&format!("select max(body) from {name} where word_terms(body, '000007')")).await.unwrap().rows(), 1);
            }
            assert!(engine.registry.all().iter().all(|kept| kept.table.metadata_bytes() > 0));
            // What a question holds may be let go of after it has ended, so the next ones look too.
            let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
            loop {
                engine.run("select 1").await.unwrap();
                has(&engine).await;
                if engine.registry.touched.lock().unwrap().is_empty() {
                    break;
                }
                assert!(std::time::Instant::now() < until, "measured again after every question: {names:?}");
            }
            assert_eq!(engine.registry.metadata_bytes(), engine.registry.all().iter().map(|kept| kept.table.metadata_bytes()).sum::<u64>());
            // One that is still held by what a question left under way is measured once more when it no longer is.
            let held = engine.registry.all()[0].table.clone();
            engine.run(&format!("select max(body) from {} where word_terms(body, '000008')", names[0])).await.unwrap();
            for _ in 0..3 {
                engine.run("select 1").await.unwrap();
                has(&engine).await;
                assert_eq!(engine.registry.touched.lock().unwrap().len(), 1);
            }
            drop(held);
            while !engine.registry.touched.lock().unwrap().is_empty() {
                assert!(std::time::Instant::now() < until, "measured again for ever: {names:?}");
                engine.run("select 1").await.unwrap();
                has(&engine).await;
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A table that is written to grows in a reader that asks nothing about
    /// it, which follows it all the same, and what it holds is counted.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_that_grows_unasked_is_measured_again() {
        let dir = scratch("grows");
        let catalog = Catalog::memory();
        let mut table = written(&catalog, &dir, "one.logs").await;
        write(&mut table, "first", 3).await;
        let engine = Engine::with_catalog(&[], &Options::default(), Some(catalog.clone())).unwrap();
        count(&engine, "one.logs").await.unwrap();
        has(&engine).await;
        engine.run("select 1").await.unwrap();
        has(&engine).await;
        let before = engine.tables_kept_bytes().0;
        let following = engine.follow(std::time::Duration::from_millis(5));
        for n in 0..8 {
            write(&mut table, &format!("more{n}"), 3).await;
        }
        let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while engine.registry.all()[0].table.snapshot().is_none_or(|(_, _, files)| files < 9) {
            assert!(std::time::Instant::now() < until, "not followed");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        following.abort();
        while engine.tables_kept_bytes().0 <= before {
            assert!(std::time::Instant::now() < until, "{before} bytes held before and after");
            engine.run("select 1").await.unwrap();
            has(&engine).await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A table is found, and its list of files read, by a question that is
    /// then refused as it is planned: what it holds is counted all the same.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_found_by_a_question_at_fault_is_counted() {
        let dir = scratch("found-by-a-fault");
        let catalog = Catalog::memory();
        write(&mut written(&catalog, &dir, "one.logs").await, "only", 50).await;
        let engine = Engine::with_catalog(&[], &Options::default(), Some(catalog)).unwrap();
        assert!(matches!(engine.run_within("select nosuch from one.logs", Within::default()).await, Err(Unanswered::Question(_))));
        assert_eq!(has(&engine).await, ["one.logs"]);
        engine.run("select 1").await.unwrap();
        has(&engine).await;
        let holds = engine.registry.all()[0].table.own_bytes();
        assert_eq!(engine.tables_kept_bytes().0, holds);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What is left under way after a question may put a footer into a table,
    /// or take one out of it, once the table was let go of: nothing of that
    /// is counted, or it would be for as long as the reader runs.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_let_go_of_is_not_measured_again() {
        let dir = scratch("gone-measured");
        let catalog = Catalog::memory();
        for name in ["one.logs", "two.logs"] {
            write(&mut written(&catalog, &dir, name).await, "only", 50).await;
        }
        let engine = Engine::with_catalog(&[], &Options { tables_kept: 1, ..Options::default() }, Some(catalog)).unwrap();
        let read = async |name: &str| assert_eq!(engine.run(&format!("select max(body) from {name} where word_terms(body, '000007')")).await.unwrap().rows(), 1);
        let holds = || engine.registry.all().iter().fold((0, 0), |held, kept| (held.0 + kept.table.metadata_bytes(), held.1 + kept.table.own_bytes()));
        read("one.logs").await;
        assert_eq!(has(&engine).await, ["one.logs"]);
        // Something under way holds the footers, and not the table.
        let footers = engine.registry.all()[0].table.footers.clone();
        // And what goes through all the tables, as the look for later versions does, has the table whole: it is
        // on the list of those to be measured, and found there, though it was let go of.
        let _goer = engine.registry.all();
        read("one.logs").await;
        has(&engine).await;
        read("two.logs").await;
        assert_eq!(has(&engine).await, ["two.logs"]);
        assert!(footers.held_bytes() > 0);
        drop(footers.retain(|_| false));
        for _ in 0..2 {
            engine.run("select 1").await.unwrap();
            has(&engine).await;
        }
        drop(footers);
        // The other table's footer is packed beside the question that read it, and that may end after the questions
        // above have: its packed form is then held, and counted when the next question has ended.
        let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while engine.registry.all()[0].table.footers.packed().0 == 0 {
            assert!(std::time::Instant::now() < until, "no footer was packed");
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        engine.run("select 1").await.unwrap();
        has(&engine).await;
        assert_eq!((engine.registry.metadata_bytes(), engine.tables_kept_bytes().0), holds());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The tables found in the catalog hold no more together than they may,
    /// but for the last few asked about: one whose list alone is more is not
    /// read again for each question.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_tables_kept_are_held_to_their_bytes_as_to_their_number() {
        let dir = scratch("by-bytes");
        let catalog = Catalog::memory();
        let names: Vec<String> = (0..30).map(|n| format!("w{n:02}.logs")).collect();
        for name in &names {
            write(&mut written(&catalog, &dir, name).await, "only", 20).await;
        }
        let held = |engine: &Engine| engine.registry.all().iter().map(|kept| kept.table.own_bytes()).sum::<u64>();
        let mut each = 0;
        for (tables, kept) in [(0, 30), (20, 20), (1, KEPT_WHATEVER)] {
            let engine = Engine::with_catalog(&[], &Options { tables_kept_bytes: tables * each, ..Options::default() }, Some(catalog.clone())).unwrap();
            for name in &names {
                assert_eq!(engine.run(&format!("select max(body) from {name} where word_terms(body, '000007')")).await.unwrap().rows(), 1);
            }
            assert_eq!(has(&engine).await, names[30 - kept..], "room for {tables}");
            // What those let go of held of the other allowance is given back too. What lands when its question
            // has ended, as the packed form of a footer may, is counted when the next one has.
            let until = std::time::Instant::now() + std::time::Duration::from_secs(20);
            loop {
                let metadata: u64 = engine.registry.all().iter().map(|kept| kept.table.metadata_bytes()).sum();
                let (counted, holds) = ((engine.registry.metadata_bytes(), engine.tables_kept_bytes()), (metadata, (held(&engine), tables * each)));
                if metadata > 0 && counted == holds {
                    break;
                }
                assert!(std::time::Instant::now() < until, "counted {counted:?}, and they hold {holds:?}");
                engine.run("select 1").await.unwrap();
                has(&engine).await;
            }
            assert_eq!(engine.tables_kept(), (4096, kept, 30 - kept as u64));
            each = held(&engine).div_ceil(kept as u64);
            assert!(each > 1 << 10);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The tables of one bucket are read by one client, each at its own
    /// place, as it would be by a client of its own.
    #[tokio::test]
    async fn the_tables_of_a_bucket_share_a_client() {
        let catalog = Catalog::memory();
        let engine = Engine::with_catalog(&[], &Options::default(), Some(catalog.clone())).unwrap();
        for scheme in ["s3", "gs"] {
            let at = |location: &str, name: &str| engine.maker.store_in(&format!("{scheme}://{location}"), &catalog, &TableName::parse(name).unwrap()).unwrap();
            let (one, two, other) = (at("lake/tables/one/logs", "one.logs"), at("lake/tables/two/logs/", "two.logs"), at("pond/tables/one/logs", "three.logs"));
            assert!(Arc::ptr_eq(&one.store, &two.store) && !Arc::ptr_eq(&one.store, &other.store));
            for (store, location, name) in [(&one, "lake/tables/one/logs", "one.logs"), (&two, "lake/tables/two/logs/", "two.logs"), (&other, "pond/tables/one/logs", "three.logs")] {
                let own = engine.maker.store(&format!("{scheme}://{location}")).unwrap();
                assert_eq!((&store.url, &store.prefix, store.key("metadata/x"), store.again.is_some()), (&own.url, &own.prefix, own.key("metadata/x"), own.again.is_some()));
                assert_eq!(store.pointer.as_ref().unwrap().table.to_string(), name);
            }
        }
    }

    /// Two names of the catalog that read alike put together are two tables.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_name_with_a_dot_in_it_is_not_anothers() {
        let dir = scratch("dots");
        let catalog = Catalog::memory();
        write(&mut written(&catalog, &dir, "a.b.c").await, "only", 7).await;
        let engine = Engine::with_catalog(&[], &Options::default(), Some(catalog)).unwrap();
        assert!(count(&engine, r#""a.b".c"#).await.unwrap().contains(r#""n":7"#));
        assert!(count(&engine, r#"a."b.c""#).await.is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_does_not_start_with_a_table_named_as_a_workspaces() {
        let dir = scratch("dotted");
        let own = made(None, &dir, "plain.x", siglake::batch::Shape::Otel).await;
        for name in ["public.x", "default.x", "acme.x", "datafusion.default.x"] {
            for catalog in [None, Some(Catalog::memory())] {
                let why = Engine::with_catalog(&[(name.to_string(), own.clone())], &Options::default(), catalog).err().unwrap_or_else(|| panic!("started with {name}"));
                assert!(format!("{why:#}").contains(crate::DOTTED) && format!("{why:#}").contains(name), "{name}: {why:#}");
            }
        }
        // Named by one word it is the default workspace's, asked for alone or with the workspace's name.
        let engine = Engine::with_catalog(&[("x".to_string(), own)], &Options::default(), Some(Catalog::memory())).unwrap();
        assert!(count(&engine, "x").await.unwrap().contains(r#""n":0"#));
        assert!(count(&engine, "default.x").await.unwrap().contains(r#""n":0"#));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_that_cannot_be_asked_for_is_not_listed_beside_the_one_its_name_finds() {
        let dir = scratch("listed-once");
        let catalog = Catalog::memory();
        // The catalog's default workspace has a `logs` of spans and an `other`; the reader is started with a `logs` of its own.
        made(Some(&catalog), &dir, "default.logs", siglake::batch::Shape::Traces).await;
        made(Some(&catalog), &dir, "default.other", siglake::batch::Shape::Otel).await;
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        let own = made(None, &dir, "plain.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), own)], &Options::default(), Some(catalog)).unwrap();
        let names = |listed: Vec<crate::Listed>| listed.into_iter().map(|table| table.name).collect::<Vec<_>>();
        assert_eq!(names(engine.listed(None).await.unwrap()), ["acme.logs", "default.other", "logs"]);
        assert_eq!(names(engine.listed(Some(&["default".to_string()])).await.unwrap()), ["default.other", "logs"]);
        assert_eq!(names(engine.listed(Some(&["acme".to_string()])).await.unwrap()), ["acme.logs"]);
        // Each name listed is one a question may ask by, and `default.logs` is the reader's own: of logs, and not of spans.
        engine.run("select severity_text from default.logs").await.unwrap();
        engine.run("select severity_text from logs").await.unwrap();
        engine.run("select count(*) from default.other").await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_refusal_of_memory_says_what_all_questions_hold_only_to_who_may_be_told_of_all() {
        // Questions may hold 2 MiB together: the held side of a join of two million numbers is more. On one
        // thread, so that the join's is the step refused: groups, a sort and rows passed between threads try
        // to put what they hold on disk when they are refused, and say that there is none.
        let engine = Engine::with_catalog(&[], &Options { questions_memory_bytes: 2 << 20, target_partitions: 1, ..Options::default() }, None).unwrap();
        let sql = "select count(*) from generate_series(1, 2000000) a join generate_series(1, 2000000) b on a.value = b.value";
        let asked_as = |workspaces: Option<&[&str]>| Within { workspaces: workspaces.map(|of| of.iter().map(|workspace| workspace.to_string()).collect()), ..Within::default() };
        for (workspaces, of_all) in [(None, true), (Some(&["*"][..]), true), (Some(&["acme", "*"][..]), true), (Some(&["acme"][..]), false)] {
            let why = engine.run_within(sql, asked_as(workspaces)).await.err().unwrap_or_else(|| panic!("answered within 2 MiB"));
            let said = why.to_string();
            assert!(matches!(why, Unanswered::Memory(_)) && said.contains("more bytes of memory were asked for"), "{workspaces:?}: {said}");
            assert_eq!(said.contains("they may hold 2 MiB and hold"), of_all, "{workspaces:?}: {said}");
            assert_eq!(said.contains("every question's"), of_all, "{workspaces:?}: {said}");
            // And as its rows are given, where the refusal may come after the first of them.
            let said = match engine.rows_within(sql, asked_as(workspaces)).await {
                Err(why) => why.to_string(),
                Ok(mut rows) => loop {
                    match rows.next().await {
                        Some(Err(why)) => break why.to_string(),
                        Some(Ok(_)) => {}
                        None => panic!("answered within 2 MiB"),
                    }
                },
            };
            assert_eq!(said.contains("they may hold 2 MiB and hold"), of_all, "{workspaces:?}: {said}");
            assert!(said.contains("more bytes of memory were asked for"), "{workspaces:?}: {said}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_that_scans_no_table_says_nothing_of_a_file_list() {
        let dir = scratch("no-list");
        let mine = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("mine".to_string(), mine)], &Options::default(), None).unwrap();
        for sql in ["select 7 as seven", "select count(*) from generate_series(1, 3)"] {
            let stats = engine.run(sql).await.unwrap().stats;
            assert!(stats.get("file_list").is_none() && stats.get("elapsed_ms").is_some(), "{sql}: {stats}");
        }
        let stats = engine.run("select count(*) from mine").await.unwrap().stats;
        assert!(stats["file_list"].is_boolean(), "{stats}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_plan_of_what_is_no_question_is_refused_before_any_table_is_looked_for() {
        let dir = scratch("plan-of");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[], &Options::default(), Some(catalog)).unwrap();
        let other = || Within { workspaces: Some(vec!["other".to_string()].into()), ..Within::default() };
        // By the plan alone, a token's words having been its first check at
        // the endpoint: of a table that is there and of one that is not the
        // refusal is the same, and neither is looked for.
        for sql in ["explain describe acme.logs", "explain describe acme.nothere", "explain show tables", "explain explain select count(*) from acme.logs"] {
            for within in [other(), Within::default()] {
                let why = engine.run_within(sql, within).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
                assert!(matches!(why, Unanswered::Question(_)) && why.to_string().contains(crate::PLAN_OF_A_QUERY), "{sql}: {why}");
            }
            let why = engine.explained(sql, None).await.err().unwrap_or_else(|| panic!("{sql} was planned"));
            assert!(matches!(why, Unanswered::Question(_)) && why.to_string().contains(crate::PLAN_OF_A_QUERY), "{sql}: {why}");
        }
        assert!(engine.tables().is_empty(), "a table was found for a statement that is refused whatever it names");
        // EXPLAIN of a question is answered in each form it has, and a
        // token is held to what the question reads.
        for sql in ["explain select count(*) from acme.logs", "explain analyze select count(*) from acme.logs", "explain verbose select count(*) from acme.logs", "explain format tree select count(*) from acme.logs"] {
            engine.run_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
            let why = engine.run_within(sql, other()).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
            assert!(matches!(why, Unanswered::NotFor), "{sql}: {why}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Where `SIGLAKE_TEST_CATALOG` names a database: while another session
    /// has the catalog's tables locked, for longer than a statement waits
    /// there, the reader answers for the table it has read as it does with
    /// the catalog away, at once and from the version it last saw. It goes on
    /// from the newest when they are let go of, and leaves nothing waiting
    /// in the database meanwhile, over the one connection it has.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_answers_while_the_catalog_is_locked() {
        let Some(url) = std::env::var("SIGLAKE_TEST_CATALOG").ok().filter(|url| !url.trim().is_empty()) else { return };
        let session = |url: String| async move {
            let (session, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await.unwrap();
            tokio::spawn(connection);
            session
        };
        // A database of the test's own: the others have theirs to themselves.
        let name = format!("own_reader_{}", std::process::id());
        let own = format!("{}/{name}", url.trim().rsplit_once('/').unwrap().0);
        let first = session(url.trim().to_string()).await;
        first.batch_execute(&format!("CREATE DATABASE {name}")).await.unwrap();
        let dir = scratch("locked");
        let lock_wait = std::time::Duration::from_secs(1);
        let made_by = Catalog::postgres(&own);
        made(Some(&made_by), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        let reads = Catalog::postgres_waiting(&format!("{own}?application_name=reader"), lock_wait);
        let engine = Engine::with_catalog(&[], &Options::default(), Some(reads)).unwrap();
        let sql = "select count(*) from acme.logs";
        engine.run(sql).await.unwrap();
        let following = engine.follow(std::time::Duration::from_millis(100));

        let (holder, looker) = (session(own.clone()).await, session(own.clone()).await);
        holder.batch_execute("BEGIN; LOCK TABLE iceberg_tables IN ACCESS EXCLUSIVE MODE").await.unwrap();
        let (from, before) = (std::time::Instant::now(), siglake::catalog::locks_waited_out());
        let mut most = 0.0f64;
        while from.elapsed() < lock_wait * 4 {
            let asked = std::time::Instant::now();
            engine.run(sql).await.unwrap_or_else(|why| panic!("{:?}: {why}", from.elapsed()));
            assert!(asked.elapsed() < lock_wait / 2, "{:?}", asked.elapsed());
            let seen = looker.query("SELECT extract(epoch FROM clock_timestamp() - query_start)::float8, cardinality(pg_blocking_pids(pid)) > 0 FROM pg_stat_activity WHERE application_name = 'reader'", &[]).await.unwrap();
            assert_eq!(seen.len(), 1);
            most = most.max(seen.iter().filter(|row| row.get(1)).map(|row| row.get(0)).fold(0.0, f64::max));
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(most > 0.5 && most < 1.5, "{most} s");
        assert!(siglake::catalog::locks_waited_out() >= before + 2);
        // One it has not read is told to ask again, as with the catalog away.
        let unread = engine.run_within("select count(*) from acme.others", Within::default()).await.err().expect("no table was read by that name");
        assert!(matches!(unread, Unanswered::Away(_)), "{unread}");
        holder.batch_execute("ROLLBACK").await.unwrap();
        let unread = engine.run_within("select count(*) from acme.others", Within::default()).await.err().expect("there is no such table");
        assert!(!matches!(unread, Unanswered::Away(_)), "{unread}");
        engine.run(sql).await.unwrap();
        following.abort();
        drop((engine, holder, looker, made_by));
        first.batch_execute(&format!("DROP DATABASE {name} WITH (FORCE)")).await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_name_only_called_for_rows_is_not_asked_of_the_catalog() {
        let acme = || Within { workspaces: Some(vec!["acme".to_string()].into()), ..Within::default() };
        let calls = ["select count(*) as n from generate_series(1, 3)", "select count(*) as n from range(1, 4) a, generate_series(1, 2) b", "explain select * from range(1, 4)"];
        // A catalog that is away: whatever is asked of it fails, and a
        // question that names no table asks it nothing.
        let away = Catalog::postgres("postgres://nobody@127.0.0.1:1/none");
        let engine = Engine::with_catalog(&[], &Options::default(), Some(away)).unwrap();
        for sql in calls {
            for within in [acme(), Within::default()] {
                let asked = engine.run_within(sql, within).await;
                assert!(asked.is_ok(), "{sql}: {:?}", asked.err().map(|why| why.to_string()));
            }
            engine.explained(sql, acme().workspaces.as_deref()).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
        }
        // A catalog that has a table of a function's name in the default
        // workspace: a call of the function finds and reads nothing of it,
        // for a token that is not for that workspace or for one that is.
        let dir = scratch("only-called");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "default.range", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[], &Options::default(), Some(catalog)).unwrap();
        for sql in calls {
            engine.run_within(sql, acme()).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
            engine.run_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
        }
        assert!(engine.tables().is_empty(), "{:?}", engine.tables().into_iter().map(|(name, _)| name).collect::<Vec<_>>());
        // Named as a table, it is the catalog's table, beside a call or alone.
        assert!(count(&engine, "range").await.unwrap().contains(r#""n":0"#));
        engine.run("select count(*) from \"range\" a, range(1, 3) b").await.unwrap();
        assert_eq!(engine.tables().len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_range_series_or_like_call_does_not_read_a_table_of_its_name() {
        let dir = scratch("calls-read-none");
        let range = made(None, &dir, "plain.range", siglake::batch::Shape::Otel).await;
        let logs = made(None, &dir, "plain.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("range".to_string(), range), ("logs".to_string(), logs)], &Options::default(), None).unwrap();
        let read = |name: &str| engine.tables().into_iter().find(|(named, _)| named == name).unwrap().1.snapshot().is_some();
        // Called for rows, `range` is SQL's own, and the table of that name is left alone,
        for sql in ["select count(*) from range(1, 5)", "select count(*) from range(1, 5) a join range(1, 3) b on a.value = b.value", "explain select count(*) from range(1, 5)"] {
            engine.run(sql).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
            assert!(!read("range") && !read("logs"), "{sql}");
        }
        // and named as a table it is read before its plan is made, as any is.
        engine.run(r#"describe "range""#).await.unwrap();
        assert!(read("range") && !read("logs"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_task_that_ended_without_its_result_is_told_in_the_readers_words() {
        const SECRET: &str = "the salary in row 4 is 7000";
        let panicked = || async { tokio::spawn(async { panic!("{SECRET}") }).await.expect_err("the task panicked") };
        assert!(panicked().await.to_string().contains(SECRET));
        // As DataFusion hands it on, alone and under what else it says of it,
        let of = Unanswered::of(datafusion::error::DataFusionError::External(Box::new(panicked().await)));
        let under = Unanswered::of(datafusion::error::DataFusionError::External(Box::new(panicked().await)).context("the sort of the rows"));
        // and as the reader's own waiting for a task does.
        let own = Unanswered::failed(anyhow::Error::new(panicked().await).context("the look for a later version of the table"));
        for why in [of, under, own] {
            assert!(matches!(why, Unanswered::Failed(_)), "{why}");
            assert_eq!(why.to_string(), crate::TASK_ENDED);
        }
        // What is no such task's is said as it was.
        let other = Unanswered::failed(anyhow::anyhow!("the file is not there"));
        assert_eq!(other.to_string(), "the file is not there");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_settles_the_tables_its_plan_scans_and_no_other() {
        let dir = scratch("settles");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        made(Some(&catalog), &dir, "other.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[], &Options::default(), Some(catalog.clone())).unwrap();
        let within = |of: &[&str]| Within { workspaces: Some(of.iter().map(|workspace| workspace.to_string()).collect()), ..Within::default() };
        for sql in ["select count(*) from acme.logs", "select count(*) from other.logs"] {
            engine.run(sql).await.unwrap();
        }
        let other = engine.tables().into_iter().find(|(named, _)| named == "other.logs").unwrap().1;
        // The look for a later version of the other workspace's table has failed, and no question has been told yet.
        const WHY: &str = "the store of the other workspace's table did not answer";
        other.look_failed(WHY);
        // A question of acme's is answered, whole and a batch at a time, and so is one of no table: none is told of it.
        for sql in ["select count(*) from acme.logs", "select count(*) from acme.logs a join acme.logs b on a.body = b.body", "select count(*) from generate_series(1, 3)"] {
            engine.run_within(sql, within(&["acme"])).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
            let mut rows = engine.rows_within(sql, within(&["acme"])).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
            while let Some(batch) = rows.next().await {
                batch.unwrap_or_else(|why| panic!("{sql}: {why}"));
            }
        }
        let attributes = |table: &str, key: Option<&str>| {
            let body = key.map_or(serde_json::json!({"table": table}), |key| serde_json::json!({"table": table, "key": key}));
            Arc::new(crate::provider::attributes::Asked::read(body.to_string().as_bytes(), key.is_some()).unwrap().0)
        };
        engine.attributes_within(&attributes("acme.logs", None), within(&["acme"])).await.unwrap();
        // The question that reads the table is the one told, once: the next finds nothing left to wait for.
        let why = engine.run_within("select count(*) from other.logs", within(&["other"])).await.err().expect("the look failed");
        assert!(matches!(why, Unanswered::Failed(_)) && why.to_string().contains(WHY), "{why}");
        engine.run_within("select count(*) from other.logs", within(&["other"])).await.unwrap();
        // And so is one of its attributes, which reads it in no scan of its own.
        for key in [None, Some("service_name")] {
            other.look_failed(WHY);
            let why = engine.attributes_within(&attributes("other.logs", key), within(&["other"])).await.err().expect("the look failed");
            assert!(matches!(why, Unanswered::Failed(_)) && why.to_string().contains(WHY), "{why}");
            engine.attributes_within(&attributes("other.logs", key), within(&["other"])).await.unwrap();
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn public_is_a_workspaces_name_and_default_the_readers_own() {
        let dir = scratch("public");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "public.logs", siglake::batch::Shape::Otel).await;
        made(Some(&catalog), &dir, "default.traces", siglake::batch::Shape::Traces).await;
        let logs = made(None, &dir, "plain.logs", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), logs.clone())], &Options::default(), Some(catalog.clone())).unwrap();
        let within = |of: &[&str]| Within { workspaces: Some(of.iter().map(|workspace| workspace.to_string()).collect()), ..Within::default() };
        let named = |engine: &Engine| engine.tables().into_iter().map(|(name, _)| name).collect::<Vec<_>>();
        // `public.logs` is the table of the workspace `public`, to whoever may ask of it, and to no one else.
        for sql in ["select count(*) from public.logs", "select count(*) from datafusion.public.logs", "describe public.logs", "explain select count(*) from public.logs"] {
            assert_eq!(engine.workspaces_asked(sql).unwrap(), ["public"], "{sql}");
            engine.run_within(sql, within(&["public"])).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
            let why = engine.run_within(sql, within(&["default"])).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
            assert!(matches!(why, Unanswered::NotFor), "{sql}: {why}");
        }
        assert_eq!(named(&engine), ["logs", "public.logs"]);
        let tables = engine.tables();
        let of = |name: &str| engine.registry.workspace_of(&tables.iter().find(|(named, _)| named == name).unwrap().1);
        assert_eq!((of("logs"), of("public.logs")), (Some("default".to_string()), Some("public".to_string())));
        // The reader's own `logs` is of the default workspace by either name, and not `public`'s to ask.
        for sql in ["select count(*) from logs", "select count(*) from default.logs", "select count(*) from datafusion.default.logs", "describe default.logs"] {
            assert_eq!(engine.workspaces_asked(sql).unwrap(), ["default"], "{sql}");
            engine.run_within(sql, within(&["default"])).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
            let why = engine.run_within(sql, within(&["public"])).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
            assert!(matches!(why, Unanswered::NotFor), "{sql}: {why}");
        }
        // Named either way it is the one table: none was looked for in the catalog under the name.
        assert_eq!(named(&engine), ["logs", "public.logs"]);
        // A table of the default workspace that the reader was not started with is the catalog's, by either name.
        engine.run_within("select count(*) from traces", within(&["default"])).await.unwrap();
        engine.run_within("select count(*) from default.traces", within(&["default"])).await.unwrap();
        assert_eq!(named(&engine), ["logs", "public.logs", "default.traces"]);
        let why = engine.run_within("select count(*) from traces", within(&["public"])).await.err().unwrap();
        assert!(matches!(why, Unanswered::NotFor), "{why}");
        // Named with its workspace, the reader's own table is read before a plan is made of it, as it is when named alone.
        let fresh = Engine::with_catalog(&[("logs".to_string(), logs.clone())], &Options::default(), None).unwrap();
        assert!(fresh.tables()[0].1.snapshot().is_none());
        fresh.run("describe default.logs").await.unwrap();
        assert!(fresh.tables()[0].1.snapshot().is_some());
        // Without a workspace of that name, and without a catalog at all, `public.logs` is a table that is not there.
        let without = Engine::with_catalog(&[("logs".to_string(), logs.clone())], &Options::default(), Some(Catalog::memory())).unwrap();
        let alone = Engine::with_catalog(&[("logs".to_string(), logs)], &Options::default(), None).unwrap();
        for engine in [&without, &alone] {
            for sql in ["select count(*) from public.logs", "select count(*) from datafusion.public.logs", "describe public.logs"] {
                let why = engine.run_within(sql, Within::default()).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
                assert!(matches!(why, Unanswered::Table(_)), "{sql}: {why}");
            }
            engine.run("select count(*) from default.logs").await.unwrap();
            engine.run("select count(*) from logs").await.unwrap();
            assert_eq!(named(engine), ["logs"]);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_plan_reads_only_of_the_workspaces_it_may_whatever_its_words_named() {
        let dir = scratch("within");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        made(Some(&catalog), &dir, "other.logs", siglake::batch::Shape::Otel).await;
        let logs = made(None, &dir, "plain.logs", siglake::batch::Shape::Otel).await;
        let range = made(None, &dir, "plain.range", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("logs".to_string(), logs), ("range".to_string(), range)], &Options::default(), Some(catalog.clone())).unwrap();
        let within = |of: &[&str]| Within { workspaces: Some(of.iter().map(|workspace| workspace.to_string()).collect()), ..Within::default() };
        // Asked with what a token for `acme` alone may read: the words are not looked at here.
        let reads_another = [
            "select count(*) from logs",
            "select count(*) from other.logs",
            "select count(*) from default.logs",
            "select count(*) from datafusion.default.logs",
            "select 1 where exists (select 1 from logs)",
            "select (select count(*) from logs) as n",
            "select 1 where 1 in (select 1 from logs)",
            "select 1 where 1 > all (select 1 from logs)",
            "with held as (select * from logs) select count(*) from held",
            "select count(*) from acme.logs a join logs b on a.body = b.body",
            "select count(*) from acme.logs a where exists (select 1 from acme.logs b where b.body = a.body and exists (select 1 from other.logs c where c.body = b.body))",
            "select 1 union all select count(*) from logs",
            "select count(*) from acme.logs group by body having count(*) > (select count(*) from logs)",
            "select body from acme.logs order by (select count(*) from logs)",
            "explain select count(*) from logs",
            "explain analyze select count(*) from logs",
            "describe logs",
            "describe other.logs",
            "describe select * from logs",
            "describe select 1 where exists (select 1 from logs)",
            // In either term of a query that calls itself.
            "with recursive n as (select count(*) as i from logs union all select i + 1 from n where i < 3) select count(*) from n",
            "with recursive n as (select 1 as i union all select i + 1 from n where i < 3 and exists (select 1 from logs)) select count(*) from n",
            "with recursive n as (select 1 as i union all select n.i + 1 from n join logs on n.i < 3) select count(*) from n",
        ];
        for sql in reads_another.iter().chain(&READS_THE_DEFAULT_WORKSPACE) {
            let why = engine.run_within(sql, within(&["acme"])).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
            assert!(matches!(why, Unanswered::NotFor), "{sql}: {why}");
            assert_eq!(why.to_string(), crate::NOT_FOR);
            let why = engine.rows_within(sql, within(&["acme"])).await.err().unwrap_or_else(|| panic!("{sql} was begun"));
            assert!(matches!(why, Unanswered::NotFor), "{sql}: {why}");
            let why = engine.explained(sql, within(&["acme"]).workspaces.as_deref()).await.err().unwrap_or_else(|| panic!("{sql} was planned"));
            assert!(matches!(why, Unanswered::NotFor), "{sql}: {why}");
            // With every workspace it reads, and with none said, it is answered.
            engine.run_within(sql, within(&["acme", "default", "other"])).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
            engine.run_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
        }
        // What reads of `acme` alone, or of no table, is answered.
        let reads_its_own = [
            "select count(*) from acme.logs",
            "select count(*) from generate_series(1, 3)",
            "select count(*) from range(1) a, range(2) b",
            "with logs as (select 1 as one) select * from logs",
            "with recursive n as (select 1 as i union all select i + 1 from n where i < 3) select count(*) from n",
            "with recursive n as (select count(*) as i from acme.logs union all select i + 1 from n where i < 3) select count(*) from n",
            "select 1 where exists (select 1 from acme.logs)",
            "describe acme.logs",
            "describe select * from acme.logs",
            "explain select count(*) from acme.logs",
            "select 1",
        ];
        for sql in reads_its_own {
            engine.run_within(sql, within(&["acme"])).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
            assert!(engine.rows_within(sql, within(&["acme"])).await.is_ok(), "{sql}");
            engine.explained(sql, within(&["acme"]).workspaces.as_deref()).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
        }
        // A table that is not there is still told so, and a statement that does not read is still refused for that.
        let why = engine.run_within("select count(*) from acme.nowhere", within(&["acme"])).await.err().unwrap();
        assert!(matches!(why, Unanswered::Table(_)), "{why}");
        let why = engine.run_within("insert into logs select * from logs", within(&["acme"])).await.err().unwrap();
        assert!(matches!(why, Unanswered::Question(_)), "{why}");
        // The workspace is the one a table was added as, and no other table's of the same place.
        let tables = engine.tables();
        let of = |name: &str| engine.registry.workspace_of(&tables.iter().find(|(named, _)| named == name).unwrap().1);
        assert_eq!((of("logs"), of("range"), of("acme.logs"), of("other.logs")), (Some("default".to_string()), Some("default".to_string()), Some("acme".to_string()), Some("other".to_string())));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Rows from a place the reader has not been told of.
    #[derive(Debug)]
    struct Unknown;

    impl datafusion::catalog::TableFunctionImpl for Unknown {
        fn call_with_args(&self, _args: datafusion::catalog::TableFunctionArgs) -> Result<Arc<dyn TableProvider>, DataFusionError> {
            Ok(Arc::new(datafusion::datasource::empty::EmptyTable::new(siglake::batch::logs_schema())))
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_plan_that_reads_what_the_reader_does_not_know_is_for_no_token_of_a_workspace() {
        let engine = Engine::with_catalog(&[], &Options::default(), Some(Catalog::memory())).unwrap();
        engine.ctx.register_udtf("unknown", Arc::new(Unknown));
        let acme = || Within { workspaces: Some(vec!["acme".to_string()].into()), ..Within::default() };
        for sql in ["select count(*) from unknown()", "select 1 where exists (select 1 from unknown())", "select count(*) from range(1) a, unknown() b"] {
            // Its words name no table of any workspace, and its plan is what refuses it.
            assert_eq!(engine.workspaces_asked(sql).unwrap(), Vec::<String>::new(), "{sql}");
            let why = engine.run_within(sql, acme()).await.err().unwrap_or_else(|| panic!("{sql} was answered"));
            assert!(matches!(why, Unanswered::NotFor), "{sql}: {why}");
            engine.run_within(sql, Within::default()).await.unwrap_or_else(|why| panic!("{sql}: {why}"));
        }
    }

    /// What is asked of a table's attributes is planned over tables made
    /// for it, which are of the workspace of the one they read. The words
    /// of such a question are looked at first ([`Engine::run_within`]): here
    /// its plan alone is what is asked.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_look_at_a_tables_attributes_is_of_the_tables_workspace() {
        use crate::provider::attributes::{plan, Asked};
        let dir = scratch("attributes-within");
        let catalog = Catalog::memory();
        for name in ["acme.logs", "other.logs"] {
            made(Some(&catalog), &dir, name, siglake::batch::Shape::Otel).await;
        }
        let engine = Engine::with_catalog(&[], &Options::default(), Some(catalog)).unwrap();
        for name in ["acme.logs", "other.logs"] {
            count(&engine, name).await.unwrap();
            let table = engine.tables().into_iter().find(|(named, _)| named == name).unwrap().1;
            for (body, values) in [(format!(r#"{{"table": "{name}"}}"#), false), (format!(r#"{{"table": "{name}", "key": "k"}}"#), true)] {
                let plan = plan(table.clone(), Arc::new(Asked::read(body.as_bytes(), values).unwrap().0)).unwrap();
                for (may, held) in [("acme", name == "acme.logs"), ("other", name == "other.logs"), ("*", true)] {
                    assert_eq!(engine.reads_within("", &plan, &[may.to_string()]).await.unwrap(), held, "{body} for {may}");
                }
            }
        }
        // A table that is not there is said to be so to none but who may ask of its workspace.
        let acme = || Within { workspaces: Some(vec!["acme".to_string()].into()), ..Within::default() };
        for (name, there) in [("acme.logs", true), ("acme.nothing", true), ("other.logs", false), ("other.nothing", false)] {
            let asked = Arc::new(Asked::read(format!(r#"{{"table": "{name}"}}"#).as_bytes(), false).unwrap().0);
            let why = engine.attributes_within(&asked, acme()).await.err();
            assert_eq!(matches!(why, Some(Unanswered::NotFor)), !there, "{name}: {why:?}");
        }
        // And one whose name says another workspace than it is of, which no
        // catalog of the reader's gives, is refused by the plan that reads it.
        let lent = Arc::new(datafusion::catalog::MemorySchemaProvider::new());
        datafusion::catalog::SchemaProvider::register_table(lent.as_ref(), "logs".into(), engine.tables().into_iter().find(|(named, _)| named == "other.logs").unwrap().1).unwrap();
        let odd = Arc::new(datafusion::catalog::MemoryCatalogProvider::new());
        datafusion::catalog::CatalogProvider::register_schema(odd.as_ref(), "acme", lent).unwrap();
        engine.ctx.register_catalog("odd", odd);
        for (body, values) in [(r#"{"table": "odd.acme.logs"}"#, false), (r#"{"table": "odd.acme.logs", "key": "k"}"#, true)] {
            let asked = Arc::new(Asked::read(body.as_bytes(), values).unwrap().0);
            engine.attributes_within(&asked, Within::default()).await.unwrap_or_else(|why| panic!("{body}: {why}"));
            let why = engine.attributes_within(&asked, acme()).await.err();
            assert!(matches!(why, Some(Unanswered::NotFor)), "{body}: {why:?}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_look_for_a_later_version_outlives_the_question_that_waited_for_it() {
        let dir = scratch("settled");
        let told = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("mine".to_string(), told)], &Options::default(), None).unwrap();
        assert!(count(&engine, "mine").await.unwrap().contains(r#""n":0"#));
        let table = engine.tables().remove(0).1;
        assert!(!table.unsettled() && !table.settle().await.unwrap());
        // A question that waits for what `settle` waits for until it is ended there.
        async fn ended_while_it_waits(table: &Arc<LogsTable>) {
            let waiting = {
                let table = table.clone();
                tokio::spawn(async move { table.settle().await })
            };
            // It has the look in its hands once the table has it no longer.
            while table.unsettled() {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            assert!(!waiting.is_finished());
            waiting.abort();
            assert!(waiting.await.unwrap_err().is_cancelled());
        }
        for later in [false, true] {
            // Ended while the look has not said what it found: the look is there for the next question,
            let (found, find) = tokio::sync::oneshot::channel::<bool>();
            table.look_with(tokio::spawn(async move { Ok(find.await.unwrap()) }));
            ended_while_it_waits(&table).await;
            assert!(table.unsettled(), "the look was lost with the question that waited for it");
            ended_while_it_waits(&table).await;
            assert!(table.unsettled(), "and with the second");
            // which waits for the same look, and is told what it found.
            found.send(later).unwrap();
            if later {
                // Ended again while the version the look found is read, which waits here for
                // the one reader a table has at a time: that there is one is not forgotten.
                let one = table.reading().await;
                ended_while_it_waits(&table).await;
                assert!(table.unsettled(), "that there is a later version was lost with the question that read it");
                drop(one);
            }
            assert_eq!(table.settle().await.unwrap(), later);
            // Settled: nothing is asked again.
            assert!(!table.unsettled() && !table.settle().await.unwrap());
        }
        // A look that failed is told to the question that waited, and is not asked again.
        table.look_with(tokio::spawn(async { anyhow::bail!("the store") }));
        assert!(table.settle().await.is_err());
        assert!(!table.unsettled() && !table.settle().await.unwrap());
        assert!(count(&engine, "mine").await.unwrap().contains(r#""n":0"#));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A question begun again for a table that had moved on begins again
    /// once what its reading before held is back, with a count of its own:
    /// so that reading's memory is neither what the reading begun again is
    /// refused for, nor held still when the question's asker is told.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_begun_again_for_a_table_that_moved_on_waits_for_what_its_reading_before_held() {
        use std::time::{Duration, Instant};
        const HELD: usize = 1 << 20;
        let (long, short) = (Duration::from_millis(600), Duration::from_millis(100));
        let dir = scratch("again");
        let told = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        let engine = std::sync::Arc::new(Engine::with_catalog(&[("mine".to_string(), told)], &Options::default(), None).unwrap());
        assert!(count(&engine, "mine").await.unwrap().contains(r#""n":0"#));
        let table = engine.tables().remove(0).1;
        assert!(!table.unsettled() && !table.settle().await.unwrap());
        async fn nothing_held(engine: &Engine) {
            let since = Instant::now();
            while (engine.questions_memory(), engine.questions_memory_returning()) != (0, 0) {
                assert!(since.elapsed() < Duration::from_secs(20), "{} bytes are held still", engine.questions_memory());
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        // Each reading holds a MiB that its tasks give back some time after
        // the reader has let go of it: the first reading's after `long`, and
        // any begun after the look that finds the table moved on after
        // `short`. The look says so once the first reading holds its MiB.
        let moved = |engine: &std::sync::Arc<Engine>, then: Duration| -> tokio::task::JoinHandle<anyhow::Result<bool>> {
            *engine.held_after.lock().unwrap() = Some((HELD, long));
            let engine = engine.clone();
            tokio::spawn(async move {
                while engine.questions_memory() < HELD {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                *engine.held_after.lock().unwrap() = Some((HELD, then));
                Ok(true)
            })
        };
        let sql = "select count(*) as n from mine";
        // Every part is looked at, and what was not as it should be is said together.
        let mut wrong: Vec<String> = Vec::new();

        // Sent as its rows are read, the reading in hand is the second: begun
        // when the first's MiB was back, with a count of its own that the
        // reader has not let go of and that holds its own MiB and no more.
        table.look_with(moved(&engine, short));
        let began = Instant::now();
        let mut rows = engine.rows_within(sql, Within::default()).await.unwrap();
        let held = (rows.mine.own().held(), rows.mine.own().was_let_go(), engine.questions_memory(), engine.questions_memory_returning());
        if held != (HELD, false, HELD, 0) || began.elapsed() < long {
            wrong.push(format!("as its rows are read: the reading in hand holds {held:?}, begun again after {:?}", began.elapsed()));
        }
        while let Some(batch) = rows.next().await {
            batch.unwrap();
        }
        assert_eq!(rows.stats(&engine)["answered_again"], 1, "{}", rows.stats(&engine));
        drop(rows);
        nothing_held(&engine).await;

        // Answered whole: when the answer is given the first reading's MiB
        // is back, and the second's is on its way, which no answer waits for.
        // The second's is held until the test has looked, and no longer: no clock decides what the look finds.
        table.look_with(moved(&engine, Duration::from_secs(3600)));
        let answer = engine.run_within(sql, Within::default()).await.unwrap();
        assert_eq!(answer.stats["answered_again"], 1, "{}", answer.stats);
        let held = (engine.questions_memory(), engine.questions_memory_returning());
        if held != (HELD, HELD) {
            wrong.push(format!("answered whole: {held:?} held and on its way back when the answer is given"));
        }
        engine.held_no_longer.notify_one();
        nothing_held(&engine).await;

        // A question that fails, each time it is read: when its asker is
        // told, nothing is held of either reading. The first's would be,
        // for longer than the second's, had it not been waited for.
        let failing = "select 10 / count(*) as n from mine";
        table.look_with(moved(&engine, short));
        let failed = engine.run_within(failing, Within::default()).await;
        assert!(matches!(failed, Err(Unanswered::Question(_))), "{:?}", failed.map(|answer| answer.stats));
        let held = (engine.questions_memory(), engine.questions_memory_returning());
        if held != (0, 0) {
            wrong.push(format!("failed whole: {held:?} held and on its way back when its asker is told"));
        }
        nothing_held(&engine).await;
        table.look_with(moved(&engine, short));
        let mut rows = engine.rows_within(failing, Within::default()).await.unwrap();
        let failed = rows.next().await;
        assert!(matches!(failed, Some(Err(Unanswered::Question(_)))), "{:?}", failed.map(|rows| rows.map(|rows| rows.num_rows())));
        let held = (engine.questions_memory(), engine.questions_memory_returning());
        if held != (0, 0) {
            wrong.push(format!("failed as its rows are read: {held:?} held and on its way back when its asker is told"));
        }
        assert_eq!(rows.stats(&engine)["answered_again"], 1, "{}", rows.stats(&engine));
        drop(rows);
        nothing_held(&engine).await;
        // A wait before each beginning again, and one for each reply that said why there was no answer.
        let waited = engine.memory_waited();
        if (waited.replies, waited.not_back) != (6, 0) {
            wrong.push(format!("the waits: {waited:?}"));
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        *engine.held_after.lock().unwrap() = None;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The wait before a question is begun again is of the question's own
    /// time: where the reading before has not given back what it held by
    /// then, the wait ends with that time and the question is out of time.
    /// With time enough the question is begun again when that is back, and
    /// answered.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_wait_before_a_question_is_begun_again_is_within_the_questions_own_time() {
        use std::time::{Duration, Instant};
        const HELD: usize = 1 << 20;
        let dir = scratch("again-in-time");
        let told = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        let engine = std::sync::Arc::new(Engine::with_catalog(&[("mine".to_string(), told)], &Options::default(), None).unwrap());
        assert!(count(&engine, "mine").await.unwrap().contains(r#""n":0"#));
        let table = engine.tables().remove(0).1;
        assert!(!table.unsettled() && !table.settle().await.unwrap());
        // The first reading holds a MiB that its tasks give back `after` the
        // reader has let go of it, or when the test says so. A reading begun
        // after the look that finds the table moved on holds nothing so.
        let moved = |engine: &std::sync::Arc<Engine>, after: Duration| -> tokio::task::JoinHandle<anyhow::Result<bool>> {
            *engine.held_after.lock().unwrap() = Some((HELD, after));
            let engine = engine.clone();
            tokio::spawn(async move {
                while engine.questions_memory() < HELD {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                *engine.held_after.lock().unwrap() = None;
                Ok(true)
            })
        };
        let sql = "select count(*) as n from mine";
        for whole in [true, false] {
            // Not given back before the question's time is over. The time is one in which the wait has
            // begun: on a machine too busy for that, a longer one is taken.
            let mut time = Duration::from_secs(1);
            loop {
                table.look_with(moved(&engine, Duration::from_secs(3600)));
                let (began, before) = (Instant::now(), engine.memory_waited());
                let within = Within { time: Some(time), ..Within::default() };
                let told = if whole { engine.run_within(sql, within).await.err() } else { engine.rows_within(sql, within).await.err() };
                assert!(matches!(told, Some(Unanswered::Time(_))) && began.elapsed() >= time, "whole {whole}: {told:?} after {:?}", began.elapsed());
                let waited = engine.memory_waited();
                // The reading's task ends when the test says so, and nothing is held.
                engine.held_no_longer.notify_one();
                let since = Instant::now();
                while (engine.questions_memory(), engine.questions_memory_returning()) != (0, 0) {
                    assert!(since.elapsed() < Duration::from_secs(20), "whole {whole}: {} bytes are held still", engine.questions_memory());
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                // One wait was begun, and it ended with the question's time: it was not as long as a wait may be.
                if (waited.replies, waited.not_back) == (before.replies + 1, before.not_back) {
                    break;
                }
                assert!(time < Duration::from_secs(16) && waited.replies == before.replies, "whole {whole}: {before:?} before and {waited:?} after a question of {time:?}");
                time *= 4;
            }
        }
        // With time enough: begun again when what the reading before held is back, and answered.
        let after = Duration::from_millis(300);
        table.look_with(moved(&engine, after));
        let began = Instant::now();
        let answer = engine.run_within(sql, Within { time: Some(Duration::from_secs(60)), ..Within::default() }).await.unwrap();
        assert!(answer.stats["answered_again"] == 1 && began.elapsed() >= after, "{} after {:?}", answer.stats, began.elapsed());
        *engine.held_after.lock().unwrap() = None;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_that_cannot_be_read_fails_the_questions_about_it_and_no_others() {
        let dir = scratch("unread");
        let told = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        // A place the reader is told a table is, where there is none.
        std::fs::create_dir_all(dir.join("plain/gone")).unwrap();
        let gone = format!("file://{}", dir.join("plain/gone").display());
        let engine = Engine::with_catalog(&[("mine".to_string(), told), ("gone".to_string(), gone)], &Options::default(), None).unwrap();
        assert!(count(&engine, "mine").await.unwrap().contains(r#""n":0"#));
        let none = count(&engine, "gone").await.unwrap_err();
        assert!(format!("{none:#}").contains("there is no table"), "{none:#}");
        // Both in one question fail, and the one that is there is answered after as before.
        assert!(engine.run("select count(*) from mine, gone").await.is_err());
        assert!(count(&engine, "mine").await.unwrap().contains(r#""n":0"#));
        assert!(engine.explain("select count(*) from mine").await.is_ok());
        // A reader told a table it cannot read does not say it is ready.
        assert!(engine.read_tables().await.is_err() && !engine.tables_read());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_with_no_catalog_has_the_tables_it_was_told() {
        let dir = scratch("told");
        let catalog = Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        let told = made(None, &dir, "plain.mine", siglake::batch::Shape::Otel).await;
        let engine = Engine::with_catalog(&[("mine".to_string(), told)], &Options::default(), None).unwrap();
        assert!(count(&engine, "mine").await.unwrap().contains(r#""n":0"#));
        assert!(count(&engine, "acme.logs").await.is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
