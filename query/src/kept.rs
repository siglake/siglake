//! The tables a reader has, and the ones it finds in a catalog.
//!
//! A reader is started with the tables it is told. With a catalog
//! (`SIGLAKE_CATALOG`) a question may also name any table the catalog keeps,
//! as `namespace.table`: the reader asks the catalog where the table is the
//! first time a question names it, tells its shape from its metadata, and
//! from then on has it as it has the tables it was started with, followed
//! for newer versions and counted with them. So a table a server made when
//! a request first named it can be asked without a reader being started
//! again, and a reader need not be told a workspace's tables one by one.
//!
//! Nothing here says who may ask which table: a reader answers for every
//! table of the catalog it is given.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::error::{DataFusionError, Result};
use siglake::catalog::{Catalog, TableName};

use crate::provider::LogsTable;
use crate::Maker;

/// The tables a reader has, each with the name questions call it by. It
/// grows as tables are found in the catalog, and never shrinks.
#[derive(Default)]
pub struct Registry {
    tables: RwLock<Vec<(String, Arc<LogsTable>)>>,
}

impl Registry {
    /// A registry of `tables`, for a rule that is given its tables at once.
    pub fn of(tables: Vec<Arc<LogsTable>>) -> Registry {
        Registry { tables: RwLock::new(tables.into_iter().map(|table| (String::new(), table)).collect()) }
    }

    pub(crate) fn add(&self, name: String, table: Arc<LogsTable>) {
        self.tables.write().expect("the tables").push((name, table));
    }

    /// The tables as they are now, each with its name.
    pub(crate) fn all(&self) -> Vec<(String, Arc<LogsTable>)> {
        self.tables.read().expect("the tables").clone()
    }

    /// The tables as they are now.
    pub(crate) fn tables(&self) -> Vec<Arc<LogsTable>> {
        self.tables.read().expect("the tables").iter().map(|(_, table)| table.clone()).collect()
    }
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.tables.read().expect("the tables").iter().map(|(name, _)| name)).finish()
    }
}

/// What a namespace's tables are found with.
struct Finder {
    catalog: Arc<Catalog>,
    maker: Arc<Maker>,
    registry: Arc<Registry>,
}

/// A reader's tables with the catalog's namespaces beside them: the schema
/// a question names is one the reader has already (where the tables it was
/// started with are), or else a namespace of the catalog.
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
        names
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        if let Some(own) = self.own.schema(name) {
            return Some(own);
        }
        // Whether the catalog has anything under the name is asked when a
        // table of it is: a namespace is there by having tables.
        let mut asked = self.asked.lock().expect("the namespaces");
        let namespace = asked.entry(name.to_string()).or_insert_with(|| Arc::new(Namespace { name: name.to_string(), finder: self.finder.clone(), found: Mutex::new(HashMap::new()), finding: tokio::sync::Mutex::new(()) }));
        Some(namespace.clone())
    }
}

/// One namespace of the catalog, as a question's schema.
struct Namespace {
    name: String,
    finder: Arc<Finder>,
    found: Mutex<HashMap<String, Arc<LogsTable>>>,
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
    fn had(&self, table: &str) -> Option<Arc<LogsTable>> {
        self.found.lock().expect("the namespace's tables").get(table).cloned()
    }

    async fn find(&self, table: &str) -> anyhow::Result<Option<Arc<LogsTable>>> {
        let _finding = self.finding.lock().await;
        if let Some(table) = self.had(table) {
            return Ok(Some(table));
        }
        let Finder { catalog, maker, registry } = self.finder.as_ref();
        let name = TableName { namespace: self.name.clone(), table: table.to_string() };
        let Some(metadata) = catalog.current(&name).await? else { return Ok(None) };
        let Some(location) = siglake::catalog::location_of(&metadata) else { anyhow::bail!("the catalog names {metadata} for {name}, which is under no table's metadata/") };
        let store = maker.store(location)?.in_catalog(catalog.clone(), name.clone());
        // Forgotten between the two asks: the catalog has no such table.
        let Some(shape) = siglake::iceberg::shape_kept(&store).await? else { return Ok(None) };
        let made = maker.make(store, shape)?;
        self.found.lock().expect("the namespace's tables").insert(table.to_string(), made.clone());
        registry.add(name.to_string(), made.clone());
        eprintln!("found the {shape} table {name} at {location}");
        Ok(Some(made))
    }
}

#[async_trait]
impl SchemaProvider for Namespace {
    /// The tables questions have named so far: the catalog is not listed.
    fn table_names(&self) -> Vec<String> {
        self.found.lock().expect("the namespace's tables").keys().cloned().collect()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        let table = match self.had(name) {
            Some(table) => Some(table),
            None => match self.find(name).await {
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
            table.load().await?;
        }
        Ok(table.map(|table| table as Arc<dyn TableProvider>))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.had(name).is_some()
    }
}

#[cfg(test)]
mod tests {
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

    fn scratch(what: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("siglake-kept-{what}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// Make an empty table of `shape` under `dir`, kept in `catalog` as
    /// `name` when one is given. Returns where it is.
    async fn made(catalog: Option<&Arc<Catalog>>, dir: &std::path::Path, name: &str, shape: siglake::batch::Shape) -> String {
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
        engine.asked("select count(*) from acme.fresh where word_terms(body, 'failed')").await.unwrap();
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
        Engine::moved(&engine.tables()).await.into_iter().map(|moved| moved.unwrap()).collect()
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
