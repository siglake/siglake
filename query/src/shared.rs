//! What a question answered by several readers together stands on, each
//! reader for a part of the tables' rows. No reader asks another yet, and
//! no question is planned or answered through anything here: it is the
//! ground, laid before the asking, and its tests need one reader only.
//!
//! **A part of a table** ([`Share`], [`Part`]). A question planned for part
//! `k` of `n` is told that the tables hold that part's rows alone, and so
//! asks the indexes of its own part of the files. The part is found from a
//! table's list of files and the files' own footers, so any reader that
//! holds the version can plan any part, and the parts together are the
//! table's rows, each once.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};

use datafusion::catalog::Session;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionState;
use object_store::path::Path;

/// What a refusal of a part says first, wherever it is said.
pub(crate) const REFUSED: &str = "a part of the question was refused";

#[derive(Debug)]
struct Refused(String);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{REFUSED}: {}", self.0)
    }
}

impl std::error::Error for Refused {}

fn refused(why: impl Into<String>) -> DataFusionError {
    DataFusionError::External(Box::new(Refused(why.into())))
}

/// The bytes of a file below which it is one part's whole.
const WHOLE_BELOW: u64 = 1 << 30;
/// The bytes of a larger file that make a stretch of its rows, each
/// stretch one part's.
const STRETCH: u64 = 64 << 20;
/// The most parts a question is of.
const MOST_PARTS: usize = 4096;

/// A table as readers name it to one another: not where it is, which is
/// not every asker's to know. The same on every reader of every build.
fn named(location: &str) -> String {
    // FNV-1a, 64 bits.
    let hash = location.trim_end_matches('/').bytes().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3));
    format!("{hash:016x}")
}

/// A part of every table's rows: part `part` of `of`. A question's plan is
/// made of it when the session it is planned in was told of it
/// ([`Share::told_to`]): a table then gives the part's rows alone, wherever
/// the plan asks what the table holds ([`crate::provider::LogsTable`]).
#[derive(Debug)]
pub(crate) struct Share {
    part: usize,
    of: usize,
    whole_below: u64,
    stretch: u64,
    /// The versions the tables are to be read at, where that is said.
    told: BTreeMap<String, u64>,
    /// The versions they were read at.
    seen: Mutex<BTreeMap<String, u64>>,
}

/// What a reader that asks for a part, or is asked for one, does with it.
#[cfg_attr(not(test), expect(dead_code, reason = "no reader asks another for a part of a question yet: until one does, a part is made and planned by the tests alone"))]
impl Share {
    /// Part `part` of `of`, counted from 0, with the versions the tables
    /// are to be read at, by their names among readers, where that is said.
    pub(crate) fn new(part: usize, of: usize, told: BTreeMap<String, u64>) -> Result<Arc<Share>> {
        Share::with_grain(part, of, told, WHOLE_BELOW, STRETCH)
    }

    /// `state` as a question of this part is planned in. It is said in the
    /// session and not kept beside the task that plans: a task begun while
    /// a plan is made would not have it, and a plan made without it is of
    /// the whole table and says nothing of that.
    pub(crate) fn told_to(self: &Arc<Self>, mut state: SessionState) -> SessionState {
        state.config_mut().set_extension(self.clone());
        state
    }

    /// The versions the part's tables were read at, by their names among
    /// readers: what two readers hold to one another before the parts they
    /// planned are put together.
    pub(crate) fn versions(&self) -> String {
        self.seen.lock().expect("the versions a part read").iter().map(|(table, version)| format!("{table}@{version}")).collect::<Vec<_>>().join(";")
    }
}

impl Share {
    fn with_grain(part: usize, of: usize, told: BTreeMap<String, u64>, whole_below: u64, stretch: u64) -> Result<Arc<Share>> {
        if part >= of || of > MOST_PARTS {
            return Err(refused(format!("there is no part {part} of {of}: a question is of {MOST_PARTS} parts at the most, counted from 0")));
        }
        Ok(Arc::new(Share { part, of, whole_below, stretch: stretch.max(1), told, seen: Mutex::new(BTreeMap::new()) }))
    }

    /// The part the question planned in `state` is of, if it is of one.
    pub(crate) fn of(state: &dyn Session) -> Option<Arc<Share>> {
        state.config().get_extension::<Share>()
    }

    /// The part's own of the table at `location`, which this reader holds
    /// at `version` with `files`, every file of that version. Refused
    /// where the question was asked at another version: a part is of the
    /// rows the other parts leave, and they are told from one list of files.
    pub(crate) fn table<'a>(&self, location: &str, version: u64, files: impl Iterator<Item = &'a Path>) -> Result<Part> {
        let table = named(location);
        if let Some(told) = self.told.get(&table).filter(|told| **told != version) {
            return Err(refused(format!("this reader holds version {version} of a table the question is asked at version {told} of")));
        }
        self.seen.lock().expect("the versions a part read").insert(table, version);
        let mut names: Vec<&Path> = files.collect();
        names.sort_unstable();
        let ranks = names.into_iter().enumerate().map(|(rank, name)| (name.clone(), rank)).collect();
        Ok(Part { part: self.part, of: self.of, whole_below: self.whole_below, stretch: self.stretch, ranks })
    }
}

/// A part of one table's files and row groups.
///
/// The table's files are counted off in the order of their names, the file
/// at rank `r` being of part `r mod n` for whatever is counted of a file as
/// a whole (what the indexes say of it), and for a scan that stops when it
/// has rows enough. A scan that reads rows to their end is of row groups: a
/// file under 1 GiB is still one part's whole; a larger one is so many
/// stretches of rows as it has 64 MiB for, stretch `s` being of part
/// `(r + s) mod n`, and a row group is of the stretch its first row is in.
/// A file that is not in the table's list is nobody's, so that a fault
/// leaves rows out, which is seen, and never counts them twice.
#[derive(Debug)]
pub(crate) struct Part {
    part: usize,
    of: usize,
    whole_below: u64,
    stretch: u64,
    /// Each file's rank among its table's, by its name.
    ranks: HashMap<Path, usize>,
}

impl Part {
    /// The part the file's first stretch is of.
    fn first(&self, file: &Path) -> Option<usize> {
        self.ranks.get(file).map(|rank| rank % self.of)
    }

    fn stretches(&self, size: u64) -> u64 {
        if size < self.whole_below { 1 } else { (size / self.stretch).max(1) }
    }

    /// Whether the file is this part's where a file is one part's whole.
    pub(crate) fn owns(&self, file: &Path) -> bool {
        self.first(file) == Some(self.part)
    }

    /// Whether a row group of the file, which is `size` bytes, may be this
    /// part's.
    pub(crate) fn reaches(&self, file: &Path, size: u64) -> bool {
        let stretches = self.stretches(size);
        self.first(file).is_some_and(|first| stretches >= self.of as u64 || (((self.part + self.of - first) % self.of) as u64) < stretches)
    }

    /// Whether the row group that begins at row `at` of the file, which is
    /// `size` bytes and `rows` rows, is this part's.
    pub(crate) fn holds(&self, file: &Path, size: u64, rows: u64, at: u64) -> bool {
        let stretches = self.stretches(size);
        let stretch = (at / rows.div_ceil(stretches).max(1)).min(stretches - 1);
        self.first(file).is_some_and(|first| (first as u64 + stretch) % self.of as u64 == self.part as u64)
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;
    use std::sync::atomic::Ordering::Relaxed;

    use arrow::array::{Array, Float64Array, RecordBatch};
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    use datafusion::common::stats::Precision;
    use datafusion::dataframe::DataFrame;
    use datafusion::logical_expr::LogicalPlan;
    use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
    use datafusion::physical_plan::ExecutionPlan;
    use siglake::batch::Shape;
    use siglake::iceberg::{Table, TableOptions};
    use siglake::index::IndexSet;
    use siglake::parquet_out::ParquetOptions;
    use siglake::sink::{SinkSpec, Store};

    use super::*;
    use crate::short::tests::{put_as, records};
    use crate::{Engine, Options};

    fn part(part: usize, of: usize, names: &[&str]) -> Part {
        let names: Vec<Path> = names.iter().map(|name| Path::from(*name)).collect();
        Share::new(part, of, BTreeMap::new()).unwrap().table("s3://bucket/table", 1, names.iter()).unwrap()
    }

    /// A table's files: the name, the bytes, and the rows of each row group.
    fn files() -> Vec<(&'static str, u64, Vec<u64>)> {
        vec![
            // Under the size a file is one part's whole.
            ("a", 200 << 20, vec![100_000; 10]),
            // 464 stretches, and more row groups than stretches.
            ("b", 29 << 30, vec![8_421; 475]),
            // Just over the size: 16 stretches for ten row groups.
            ("c", (1 << 30) + 1, vec![100; 10]),
            // Large, and one row group.
            ("d", 3 << 30, vec![5]),
        ]
    }

    #[test]
    fn every_row_group_is_one_parts_however_many_parts_there_are() {
        let files = files();
        let names: Vec<&str> = files.iter().map(|(name, _, _)| *name).collect();
        for of in [1usize, 2, 3, 4, 7, 32, 128, 4096] {
            let parts: Vec<Part> = (0..of).map(|at| part(at, of, &names)).collect();
            for (name, size, groups) in &files {
                let name = &Path::from(*name);
                let owners: Vec<usize> = (0..of).filter(|at| parts[*at].owns(name)).collect();
                assert_eq!(owners.len(), 1, "{name} of {of}");
                let (rows, mut at) = (groups.iter().sum::<u64>(), 0u64);
                for group in groups {
                    let holders: Vec<usize> = (0..of).filter(|part| parts[*part].holds(name, *size, rows, at)).collect();
                    assert_eq!(holders.len(), 1, "the row group at {at} of {name}, of {of} parts");
                    assert!(parts[holders[0]].reaches(name, *size), "the part that holds a row group of {name} is not said to reach it, of {of}");
                    // A file under the size is its owner's, every row group of it.
                    if *size < 1 << 30 {
                        assert_eq!(holders, owners, "{name} of {of}");
                    }
                    at += group;
                }
            }
        }
    }

    #[test]
    fn a_large_file_is_spread_among_the_parts() {
        let files = files();
        let names: Vec<&str> = files.iter().map(|(name, _, _)| *name).collect();
        let (name, size, groups) = &files[1];
        let name = &Path::from(*name);
        let rows = groups.iter().sum::<u64>();
        for (of, least, most) in [(4usize, 100usize, 140usize), (128, 1, 8)] {
            for at in 0..of {
                let share = part(at, of, &names);
                let held = (0..groups.len() as u64).filter(|group| share.holds(name, *size, rows, group * 8_421)).count();
                assert!((least..=most).contains(&held), "part {at} of {of} holds {held} row groups of {}", groups.len());
            }
        }
    }

    #[test]
    fn a_file_that_is_not_in_the_list_is_nobodys() {
        let share = part(0, 2, &["a", "b"]);
        let (a, b, z) = (Path::from("a"), Path::from("b"), Path::from("z"));
        assert!(share.owns(&a) && !share.owns(&b));
        assert!(!share.owns(&z) && !share.reaches(&z, 1 << 40) && !share.holds(&z, 1 << 40, 100, 0));
    }

    #[test]
    fn the_files_are_counted_off_by_their_names_in_whatever_order_they_are_listed() {
        let listed = |names: &[&str]| -> Vec<bool> { ["a", "b", "c", "d"].iter().map(|name| part(1, 2, names).owns(&Path::from(*name))).collect() };
        assert_eq!(listed(&["a", "b", "c", "d"]), [false, true, false, true]);
        assert_eq!(listed(&["d", "b", "a", "c"]), [false, true, false, true]);
    }

    #[test]
    fn there_is_no_part_beyond_the_parts() {
        for (at, of) in [(0usize, 0usize), (2, 2), (7, 3), (0, 4097)] {
            let said = Share::new(at, of, BTreeMap::new()).unwrap_err().to_string();
            assert!(said.contains(REFUSED), "{at} of {of}: {said}");
        }
        assert!(Share::new(4095, 4096, BTreeMap::new()).is_ok() && Share::new(0, 1, BTreeMap::new()).is_ok());
    }

    #[test]
    fn a_part_is_of_the_version_it_was_asked_at() {
        let none: [Path; 0] = [];
        let share = Share::new(1, 2, BTreeMap::from([(named("s3://bucket/t"), 7)])).unwrap();
        // However the place is written, it is one table.
        assert!(share.table("s3://bucket/t/", 7, none.iter()).is_ok() && share.table("s3://bucket/u", 3, none.iter()).is_ok());
        assert!(share.table("s3://bucket/t", 8, none.iter()).unwrap_err().to_string().contains(REFUSED));
        let mut read = [format!("{}@7", named("s3://bucket/t")), format!("{}@3", named("s3://bucket/u"))];
        read.sort();
        assert_eq!(share.versions(), read.join(";"));
        // The name a table has among readers is the same on every reader, of every build.
        assert_eq!(named("s3://bucket/t"), "aa1103a2c16504b0");
    }

    /// Record `row`'s time, as [`records`] makes it.
    fn time(row: usize) -> i64 {
        1_700_000_000_000_000_000 + row as i64 * 1_000_000_000
    }

    /// The rows of the table the tests of the parts read.
    const ROWS: usize = 2_300;

    /// A reader of `logs`, 2,300 log records in five files of 300 to 700
    /// rows in row groups of 97, made under `dir`, that has read the
    /// table's list of files. The table is one whose indexes hold the values
    /// of its columns and list its rows by the minute, as its files' do.
    async fn reader(dir: &std::path::Path) -> Engine {
        reader_of(dir, 4).await
    }

    /// The same, by a reader whose plans are of `streams` streams. With
    /// one, its scans read in one stream too.
    async fn reader_of(dir: &std::path::Path, streams: usize) -> Engine {
        let _ = std::fs::remove_dir_all(dir);
        let logs = format!("file://{}", dir.join("logs").display());
        let store = Store::open(&logs.parse::<SinkSpec>().unwrap(), "us-west-2").unwrap().unwrap();
        let index: IndexSet = "time-buckets,group-counts,seg3,positions,fields,minutes".parse().unwrap();
        let mut table = Table::open_or_create(store.clone(), TableOptions { positions: true, fields: true, minutes: true, index: Some(index), ..TableOptions::default() }).await.unwrap();
        let mut first = 0;
        // Not in the order of their names, nor in the order of their times.
        for (name, rows) in [("c", 500), ("a", 300), ("e", 700), ("b", 400), ("d", 400)] {
            put_as(&store, &mut table, name, &records(first, rows, "prompt"), Shape::Otel, true, &ParquetOptions { row_group_rows: 97, ..ParquetOptions::default() }).await;
            first += rows;
        }
        assert_eq!(first, ROWS);
        let scan_partitions = if streams == 1 { 1 } else { Options::default().scan_partitions };
        let engine = Engine::with_catalog(&[("logs".to_string(), logs)], &Options { target_partitions: streams, scan_partitions, ..Options::default() }, None).unwrap();
        engine.run("select count(*) from logs").await.unwrap();
        engine
    }

    /// The grains the tests deal the table by: as a reader does, where every
    /// file of the tests is one part's whole, and with every file large and
    /// every row a stretch, so that a file's row groups are dealt among the
    /// parts: the row group that begins at row `at` of the file at rank `r`
    /// is of part `(r + at) mod n`, and a row group is 97 rows.
    const GRAINS: [(u64, u64); 2] = [(WHOLE_BELOW, STRETCH), (1, 1)];

    /// Every part of `of`, at a grain.
    fn parts(of: usize, (whole_below, stretch): (u64, u64)) -> Vec<Arc<Share>> {
        (0..of).map(|at| Share::with_grain(at, of, BTreeMap::new(), whole_below, stretch).unwrap()).collect()
    }

    /// The question `sql`, as a reader takes one.
    async fn asked(engine: &Engine, sql: &str) -> DataFrame {
        engine.load_named(sql).await.unwrap();
        engine.asked(sql, None).await.unwrap_or_else(|err| panic!("{sql}: {err}"))
    }

    /// The question asked as `frame` and its plan, made of `share` where
    /// one is given. The parts of a question are planned of one asking of
    /// it, so that they are of one question, asked at one time.
    async fn planned_of(frame: &DataFrame, share: Option<&Arc<Share>>) -> Result<(LogicalPlan, Arc<dyn ExecutionPlan>)> {
        let (state, question) = frame.clone().into_parts();
        let state = match share {
            Some(share) => share.told_to(state),
            None => state,
        };
        let plan = state.create_physical_plan(&question).await?;
        Ok((question, plan))
    }

    /// The question `sql` and its plan, made of `share` where one is given.
    async fn planned(engine: &Engine, sql: &str, share: Option<&Arc<Share>>) -> (LogicalPlan, Arc<dyn ExecutionPlan>) {
        planned_of(&asked(engine, sql).await, share).await.unwrap_or_else(|err| panic!("{sql}: {err}"))
    }

    /// The rows `plan` gives, each as a line of text, in the order given.
    async fn given(engine: &Engine, plan: Arc<dyn ExecutionPlan>) -> Vec<String> {
        let batches = datafusion::physical_plan::collect(plan, engine.ctx.task_ctx()).await.unwrap();
        lines(&batches)
    }

    /// The rows of `batches`, each as a line of text. A decimal is said to
    /// nine digits: a sum of decimals comes out by the order its rows came in.
    fn lines(batches: &[RecordBatch]) -> Vec<String> {
        let mut lines = Vec::new();
        for batch in batches {
            let options = FormatOptions::default().with_null("null");
            let columns: Vec<ArrayFormatter<'_>> = batch.columns().iter().map(|column| ArrayFormatter::try_new(column.as_ref(), &options).unwrap()).collect();
            let decimals: Vec<Option<&Float64Array>> = batch.columns().iter().map(|column| column.as_any().downcast_ref::<Float64Array>()).collect();
            for row in 0..batch.num_rows() {
                let mut line = String::new();
                for (at, column) in columns.iter().enumerate() {
                    if at > 0 {
                        line.push_str(" | ");
                    }
                    match decimals[at].filter(|decimals| decimals.is_valid(row)) {
                        Some(decimals) => write!(line, "{:.8e}", decimals.value(row)).unwrap(),
                        None => write!(line, "{}", column.value(row)).unwrap(),
                    }
                }
                lines.push(line);
            }
        }
        lines
    }

    fn sorted(mut lines: Vec<String>) -> Vec<String> {
        lines.sort();
        lines
    }

    /// What the reader's table has been asked and read since it was made.
    fn work(engine: &Engine) -> (u64, u64) {
        let table = &engine.tables()[0].1;
        (table.work.files_asked.load(Relaxed), table.work.files_to_read.load(Relaxed))
    }

    /// The questions whose rows are the table's rows, or some of them: a
    /// scan to its end, of a range of time that cuts through files, of rows
    /// an index chose, and of both.
    fn scans() -> Vec<String> {
        let between = format!("timestamp_ns >= {} and timestamp_ns < {}", time(250), time(1_650));
        vec![
            "select body from logs".to_string(),
            "select body, service_name, timestamp_ns from logs".to_string(),
            format!("select body from logs where {between}"),
            "select body from logs where word_terms(body, 'answered')".to_string(),
            "select body from logs where service_name = 'svc-1'".to_string(),
            format!("select body from logs where service_name = 'svc-2' and {between}"),
            "select body from logs where body like '%00012%'".to_string(),
        ]
    }

    #[tokio::test]
    async fn the_parts_of_a_scan_are_the_tables_rows_each_once() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-scan-{}", std::process::id()));
        let engine = reader(&dir).await;
        for sql in scans() {
            let (_, whole) = planned(&engine, &sql, None).await;
            let whole = sorted(given(&engine, whole).await);
            assert!(!whole.is_empty(), "{sql}");
            for grain in GRAINS {
                for of in [1usize, 2, 3, 7] {
                    let mut together = Vec::new();
                    let mut held = 0;
                    for share in parts(of, grain) {
                        let (_, plan) = planned(&engine, &sql, Some(&share)).await;
                        let rows = given(&engine, plan).await;
                        held += usize::from(!rows.is_empty());
                        together.extend(rows);
                    }
                    // None twice, none left out: the rows are no two alike.
                    assert_eq!(sorted(together), whole, "{sql}, {of} parts at {grain:?}");
                    // And with the files dealt by row groups, more parts hold rows than there are files.
                    if grain.0 == 1 && of == 7 && whole.len() == ROWS {
                        assert_eq!(held, 7, "{sql}");
                    }
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_parts_of_a_count_add_up_to_the_count() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-count-{}", std::process::id()));
        let engine = reader(&dir).await;
        let between = format!("timestamp_ns >= {} and timestamp_ns < {}", time(250), time(1_650));
        // A count from the list of files, from the indexes, and of a range of time that cuts through files.
        for (filter, rows) in [("true".to_string(), ROWS as i64), ("word_terms(body, 'answered')".to_string(), ROWS as i64), ("service_name = 'svc-1'".to_string(), 767), (between, 1_400)] {
            let sql = format!("select count(*) from logs where {filter}");
            let (_, whole) = planned(&engine, &sql, None).await;
            assert_eq!(given(&engine, whole).await, [rows.to_string()], "{sql}");
            for grain in GRAINS {
                for of in [1usize, 2, 3, 7] {
                    let mut counted = 0i64;
                    for share in parts(of, grain) {
                        // A part is never said to be so many rows exactly, so the count is run and not put in the plan.
                        let (_, plan) = planned(&engine, &sql, Some(&share)).await;
                        let said = given(&engine, plan).await;
                        assert_eq!(said.len(), 1, "{sql}");
                        counted += said[0].parse::<i64>().unwrap();
                    }
                    assert_eq!(counted, rows, "{sql}, {of} parts at {grain:?}");
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_never_says_how_many_rows_it_is_exactly() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-exact-{}", std::process::id()));
        let engine = reader(&dir).await;
        let rows = |plan: &Arc<dyn ExecutionPlan>| StatisticsContext::new().compute_arc(plan, &StatisticsArgs::new()).unwrap().num_rows;
        // Every row of the table is so many exactly, from the list of its files.
        let (_, whole) = planned(&engine, "select body from logs", None).await;
        assert_eq!(rows(&whole), Precision::Exact(ROWS));
        // Of a part, nothing is: not of one that reads rows, and not of one with nothing to read, as two of
        // seven parts of five files are. A count said exactly is put in the plan in the place of the steps
        // that would count, and the parts of a question are put together step for step.
        for sql in ["select body from logs", "select body from logs where word_terms(body, 'answered')", "select body from logs where service_name = 'svc-1'"] {
            for (at, share) in parts(7, GRAINS[0]).iter().enumerate() {
                let (_, plan) = planned(&engine, sql, Some(share)).await;
                assert!(!matches!(rows(&plan), Precision::Exact(_)), "{sql}, part {at} of 7: {:?}\n{}", rows(&plan), words(&plan));
                assert_eq!(given(&engine, plan).await.is_empty(), at >= 5, "{sql}, part {at} of 7");
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_parts_of_the_counts_by_value_add_up_to_the_counts() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-values-{}", std::process::id()));
        let engine = reader(&dir).await;
        let between = format!("timestamp_ns >= {} and timestamp_ns < {}", time(250), time(1_650));
        let questions = [
            "select service_name, count(*) from logs group by service_name".to_string(),
            "select service_name, severity_text, count(*) from logs where word_terms(body, 'answered') group by service_name, severity_text".to_string(),
            format!("select service_name, count(*) from logs where {between} group by service_name"),
            "select date_trunc('minute', timestamp), count(*) from logs group by date_trunc('minute', timestamp)".to_string(),
        ];
        for sql in questions {
            let (_, whole) = planned(&engine, &sql, None).await;
            assert!(words(&whole).contains("CountsExec"), "{sql}:\n{}", words(&whole));
            let whole = sorted(given(&engine, whole).await);
            for grain in GRAINS {
                for of in [1usize, 2, 3, 7] {
                    let mut counts: BTreeMap<String, i64> = BTreeMap::new();
                    for share in parts(of, grain) {
                        let (_, plan) = planned(&engine, &sql, Some(&share)).await;
                        for line in given(&engine, plan).await {
                            let (values, rows) = line.rsplit_once(" | ").unwrap();
                            *counts.entry(values.to_string()).or_default() += rows.parse::<i64>().unwrap();
                        }
                    }
                    let together: Vec<String> = counts.into_iter().map(|(values, rows)| format!("{values} | {rows}")).collect();
                    assert_eq!(sorted(together), whole, "{sql}, {of} parts at {grain:?}");
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn words(plan: &Arc<dyn ExecutionPlan>) -> String {
        datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string()
    }

    #[tokio::test]
    async fn the_indexes_are_asked_of_the_parts_files_only() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-asked-{}", std::process::id()));
        let engine = reader(&dir).await;
        // Every file is asked by one reader, and by the parts together no more: a file is one part's whole.
        for sql in ["select body from logs where word_terms(body, 'answered')", "select count(*) from logs where service_name = 'svc-1'", "select service_name, count(*) from logs where word_terms(body, 'answered') group by service_name"] {
            let before = work(&engine);
            planned(&engine, sql, None).await;
            let alone = work(&engine).0 - before.0;
            assert_eq!(alone, 5, "{sql}");
            for of in [2usize, 3, 7] {
                let mut asked = Vec::new();
                for share in parts(of, GRAINS[0]) {
                    let before = work(&engine);
                    planned(&engine, sql, Some(&share)).await;
                    asked.push(work(&engine).0 - before.0);
                }
                assert_eq!(asked.iter().sum::<u64>(), alone, "{sql}, {of} parts: {asked:?}");
                assert!(*asked.iter().max().unwrap() <= alone.div_ceil(of as u64), "{sql}, {of} parts: {asked:?}");
            }
        }
        // Dealt by row groups, a part asks the files a row group of its own may be in, and reads those.
        let sql = "select body from logs where word_terms(body, 'answered')";
        for share in parts(7, GRAINS[1]) {
            let before = work(&engine);
            planned(&engine, sql, Some(&share)).await;
            let after = work(&engine);
            assert!((1..=5).contains(&(after.0 - before.0)) && after.1 - before.1 <= after.0 - before.0, "{sql}: {before:?} to {after:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_part_planned_at_another_version_than_it_was_asked_at_is_refused() {
        let dir = std::env::temp_dir().join(format!("siglake-shared-version-{}", std::process::id()));
        let engine = reader(&dir).await;
        let version = engine.tables()[0].1.snapshot().unwrap().0;
        for sql in ["select body from logs", "select count(*) from logs", "select service_name, count(*) from logs group by service_name"] {
            let frame = asked(&engine, sql).await;
            let plan = |told: BTreeMap<String, u64>| {
                let share = Share::new(0, 2, told).unwrap();
                let frame = &frame;
                async move {
                    let planned = planned_of(frame, Some(&share)).await;
                    (planned.map(|_| ()).map_err(|err| err.to_string()), share.versions())
                }
            };
            // Told no version, a part says the one it read, by the table's name among readers.
            let (planned, read) = plan(BTreeMap::new()).await;
            assert!(planned.is_ok(), "{sql}: {planned:?}");
            let (table, at) = read.split_once('@').unwrap_or_else(|| panic!("{sql}: a part that read [{read}]"));
            assert_eq!(at, version.to_string(), "{sql}");
            let (planned, again) = plan(BTreeMap::from([(table.to_string(), version)])).await;
            assert!(planned.is_ok() && again == read, "{sql}: {planned:?}, {again}");
            let (planned, _) = plan(BTreeMap::from([(table.to_string(), version + 1)])).await;
            assert!(planned.as_ref().is_err_and(|said| said.contains(REFUSED) && said.contains(&format!("version {version}"))), "{sql}: {planned:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
