//! Table-wide counts, made current by the commit itself.
//!
//! siglake 0.5 keeps the same three structures for a table (rows per time bucket,
//! rows per distinct value of a few columns, and the two crossed) in one
//! shared object that every append reads, merges into and writes back with a
//! compare-and-swap, after its commit. Readers then have to check that the
//! object has caught up with the snapshot they are reading.
//!
//! Here the committer already holds the table state in memory and already
//! wins or loses one compare-and-swap per commit. So each commit writes the
//! table's aggregates as of its own snapshot to a new object and names that
//! object in the snapshot summary. The aggregates and the rows they count
//! become visible in the same atomic step, there is no second object to race
//! on, and a reader that has a snapshot has exactly its aggregates.
//!
//! Everything is bounded: buckets widen and columns with too many values are
//! dropped (never truncated: a partial count would be wrong), so the object
//! stays small however large the table grows.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{bail, Context, Result};
use serde_json::{json, Map, Value};

use crate::index::{ColumnCounts, FileSummary, GROUP_COUNT_BYTES, HOUR_NS};

pub const FORMAT: &str = "siglake-aggregates-v1";
/// Snapshot summary property holding the location of the snapshot's aggregates.
pub const SUMMARY_KEY: &str = "siglake.aggregates";
/// Time buckets kept before their width doubles.
pub const TIME_BUCKET_CAP: usize = 2048;
/// Distinct values per column before the column is dropped, as it is where
/// they are more than [`GROUP_COUNT_BYTES`] together.
pub const GROUP_VALUE_CAP: usize = 4096;
/// Buckets per column in the crossed counts before their width doubles.
pub const TIME_GROUP_BUCKET_CAP: usize = 512;
/// Distinct values per column in one bucket before the column is dropped.
pub const TIME_GROUP_VALUE_CAP: usize = 1024;
/// Entries in the crossed counts before the largest column is dropped.
pub const TIME_GROUP_TOTAL_CAP: usize = 65_536;
/// And the bytes of their values: a quarter of a kilobyte for each of so many.
/// Every commit writes all of it again.
pub const TIME_GROUP_TOTAL_BYTES: usize = 16 << 20;

/// Counts over a set of committed files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableAggregates {
    pub rows: u64,
    pub files: u64,
    /// One hour, doubled as often as it took to stay under the bucket cap.
    pub time_width_ns: i64,
    /// Rows per time bucket, keyed by the bucket's start.
    pub time_buckets: BTreeMap<i64, u64>,
    /// Rows per distinct value of each counted column.
    pub groups: BTreeMap<String, ColumnCounts>,
    /// Columns no longer counted because a file or the table went over a cap.
    pub dropped_groups: BTreeSet<String>,
    pub time_group_width_ns: i64,
    /// Rows per distinct value of each counted column within each time bucket.
    pub time_groups: BTreeMap<String, BTreeMap<i64, ColumnCounts>>,
    pub dropped_time_groups: BTreeSet<String>,
}

impl Default for TableAggregates {
    fn default() -> Self {
        TableAggregates {
            rows: 0,
            files: 0,
            time_width_ns: HOUR_NS,
            time_buckets: BTreeMap::new(),
            groups: BTreeMap::new(),
            dropped_groups: BTreeSet::new(),
            time_group_width_ns: HOUR_NS,
            time_groups: BTreeMap::new(),
            dropped_time_groups: BTreeSet::new(),
        }
    }
}

fn floor(ts: i64, width: i64) -> i64 {
    ts.div_euclid(width) * width
}

fn add_counts(into: &mut ColumnCounts, from: &ColumnCounts) {
    into.nulls += from.nulls;
    for (value, rows) in &from.values {
        match into.values.get_mut(value) {
            Some(count) => *count += rows,
            None => {
                into.values.insert(value.clone(), *rows);
            }
        }
    }
}

fn rebucket<T>(buckets: &mut BTreeMap<i64, T>, width: i64, mut add: impl FnMut(&mut T, T)) {
    let old = std::mem::take(buckets);
    for (start, item) in old {
        match buckets.entry(floor(start, width)) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(item);
            }
            std::collections::btree_map::Entry::Occupied(mut slot) => add(slot.get_mut(), item),
        }
    }
}

impl TableAggregates {
    /// The aggregates of a single file.
    pub fn from_file(file: &FileSummary) -> Self {
        let mut out = TableAggregates { rows: file.rows, files: 1, ..Default::default() };
        for (&minute, &rows) in &file.minutes {
            *out.time_buckets.entry(floor(minute, HOUR_NS)).or_insert(0) += rows;
        }
        for (name, by_hour) in &file.groups {
            let mut total = ColumnCounts::default();
            for counts in by_hour.values() {
                add_counts(&mut total, counts);
            }
            out.groups.insert(name.clone(), total);
            out.time_groups.insert(name.clone(), by_hour.clone());
        }
        for name in &file.overflowed {
            out.dropped_groups.insert(name.clone());
            out.dropped_time_groups.insert(name.clone());
        }
        out.enforce_caps();
        out
    }

    /// Add the counts of `other`, which must cover different files.
    pub fn merge(&mut self, other: &TableAggregates) {
        if other.files == 0 {
            return;
        }
        if self.files == 0 {
            *self = other.clone();
            return;
        }
        self.rows += other.rows;
        self.files += other.files;

        let width = self.time_width_ns.max(other.time_width_ns);
        self.set_time_width(width);
        for (&start, &rows) in &other.time_buckets {
            *self.time_buckets.entry(floor(start, width)).or_insert(0) += rows;
        }

        // A column that either side stopped counting, or never counted, can
        // no longer be exact for the union.
        self.dropped_groups.extend(other.dropped_groups.iter().cloned());
        let names: BTreeSet<String> = self.groups.keys().chain(other.groups.keys()).cloned().collect();
        for name in names {
            match (self.groups.get_mut(&name), other.groups.get(&name)) {
                (Some(mine), Some(theirs)) if !self.dropped_groups.contains(&name) => add_counts(mine, theirs),
                _ => {
                    self.dropped_groups.insert(name);
                }
            }
        }
        let dropped = &self.dropped_groups;
        self.groups.retain(|name, _| !dropped.contains(name));

        let width = self.time_group_width_ns.max(other.time_group_width_ns);
        self.set_time_group_width(width);
        self.dropped_time_groups.extend(other.dropped_time_groups.iter().cloned());
        let names: BTreeSet<String> = self.time_groups.keys().chain(other.time_groups.keys()).cloned().collect();
        for name in names {
            match (self.time_groups.get_mut(&name), other.time_groups.get(&name)) {
                (Some(mine), Some(theirs)) if !self.dropped_time_groups.contains(&name) => {
                    for (&start, counts) in theirs {
                        add_counts(mine.entry(floor(start, width)).or_default(), counts);
                    }
                }
                _ => {
                    self.dropped_time_groups.insert(name);
                }
            }
        }
        let dropped = &self.dropped_time_groups;
        self.time_groups.retain(|name, _| !dropped.contains(name));

        self.enforce_caps();
    }

    fn set_time_width(&mut self, width: i64) {
        if width != self.time_width_ns {
            rebucket(&mut self.time_buckets, width, |into, rows| *into += rows);
            self.time_width_ns = width;
        }
    }

    fn set_time_group_width(&mut self, width: i64) {
        if width != self.time_group_width_ns {
            for buckets in self.time_groups.values_mut() {
                rebucket(buckets, width, |into, counts| add_counts(into, &counts));
            }
            self.time_group_width_ns = width;
        }
    }

    fn enforce_caps(&mut self) {
        while self.time_buckets.len() > TIME_BUCKET_CAP {
            self.set_time_width(self.time_width_ns * 2);
        }
        let over: Vec<String> =
            self.groups.iter().filter(|(_, counts)| counts.values.len() > GROUP_VALUE_CAP || counts.bytes() > GROUP_COUNT_BYTES).map(|(name, _)| name.clone()).collect();
        for name in over {
            // Values too long together are too long in the crossed counts as
            // well, where each stands once a bucket.
            if self.groups.remove(&name).is_some_and(|counts| counts.bytes() > GROUP_COUNT_BYTES) {
                self.time_groups.remove(&name);
                self.dropped_time_groups.insert(name.clone());
            }
            self.dropped_groups.insert(name);
        }

        while self.time_groups.values().any(|buckets| buckets.len() > TIME_GROUP_BUCKET_CAP) {
            self.set_time_group_width(self.time_group_width_ns * 2);
        }
        let over: Vec<String> = self
            .time_groups
            .iter()
            .filter(|(_, buckets)| buckets.values().any(|counts| counts.values.len() > TIME_GROUP_VALUE_CAP))
            .map(|(name, _)| name.clone())
            .collect();
        for name in over {
            self.time_groups.remove(&name);
            self.dropped_time_groups.insert(name);
        }
        let caps: [(fn(&ColumnCounts) -> usize, usize); 2] = [(|counts| counts.values.len(), TIME_GROUP_TOTAL_CAP), (ColumnCounts::bytes, TIME_GROUP_TOTAL_BYTES)];
        for (size, most) in caps {
            let size = |buckets: &BTreeMap<i64, ColumnCounts>| buckets.values().map(size).sum::<usize>();
            while self.time_groups.values().map(size).sum::<usize>() > most {
                let largest = self.time_groups.iter().max_by_key(|(_, buckets)| size(buckets)).map(|(name, _)| name.clone());
                let Some(name) = largest else { break };
                self.time_groups.remove(&name);
                self.dropped_time_groups.insert(name);
            }
        }
    }

    /// The object stored for the snapshot these aggregates describe.
    pub fn to_json(&self, snapshot_id: i64, sequence_number: i64) -> Vec<u8> {
        let counts = |c: &ColumnCounts| {
            let values: Map<String, Value> = c.values.iter().map(|(value, rows)| (value.clone(), json!(rows))).collect();
            json!({"values": values, "nulls": c.nulls})
        };
        let groups: Map<String, Value> = self.groups.iter().map(|(name, c)| (name.clone(), counts(c))).collect();
        let buckets: Map<String, Value> = self.time_buckets.iter().map(|(start, rows)| (start.to_string(), json!(rows))).collect();
        let time_groups: Map<String, Value> = self
            .time_groups
            .iter()
            .map(|(name, by_bucket)| {
                let by_bucket: Map<String, Value> = by_bucket.iter().map(|(start, c)| (start.to_string(), counts(c))).collect();
                (name.clone(), Value::Object(by_bucket))
            })
            .collect();
        json!({
            "format": FORMAT,
            "coverage": {"snapshot_id": snapshot_id, "sequence_number": sequence_number},
            "rows": self.rows,
            "files": self.files,
            "time_buckets": {"width_ns": self.time_width_ns, "buckets": buckets},
            "group_counts": groups,
            "dropped_group_columns": self.dropped_groups,
            "time_group_counts": {"width_ns": self.time_group_width_ns, "columns": time_groups},
            "dropped_time_group_columns": self.dropped_time_groups,
        })
        .to_string()
        .into_bytes()
    }

    pub fn from_json(data: &[u8]) -> Result<TableAggregates> {
        let doc: Value = serde_json::from_slice(data).context("parse table aggregates")?;
        if doc.get("format").and_then(Value::as_str) != Some(FORMAT) {
            bail!("table aggregates are not in the {FORMAT} format");
        }
        let object = |value: &Value, what: &str| value.as_object().cloned().with_context(|| format!("{what} is not an object"));
        let u64_of = |value: &Value, what: &str| value.as_u64().with_context(|| format!("{what} is not a count"));
        let start_of = |key: &str| key.parse::<i64>().with_context(|| format!("bucket start {key:?} is not a number"));
        let names = |value: &Value| -> BTreeSet<String> {
            value.as_array().map(|all| all.iter().filter_map(|v| v.as_str().map(str::to_owned)).collect()).unwrap_or_default()
        };
        let counts = |value: &Value| -> Result<ColumnCounts> {
            let mut out = ColumnCounts { nulls: u64_of(&value["nulls"], "nulls")?, ..Default::default() };
            for (name, rows) in object(&value["values"], "values")? {
                out.values.insert(name, u64_of(&rows, "a value's rows")?);
            }
            Ok(out)
        };

        let mut out = TableAggregates {
            rows: u64_of(&doc["rows"], "rows")?,
            files: u64_of(&doc["files"], "files")?,
            time_width_ns: doc["time_buckets"]["width_ns"].as_i64().context("time bucket width")?,
            time_group_width_ns: doc["time_group_counts"]["width_ns"].as_i64().context("time group width")?,
            dropped_groups: names(&doc["dropped_group_columns"]),
            dropped_time_groups: names(&doc["dropped_time_group_columns"]),
            ..Default::default()
        };
        for (start, rows) in object(&doc["time_buckets"]["buckets"], "time buckets")? {
            out.time_buckets.insert(start_of(&start)?, u64_of(&rows, "a bucket's rows")?);
        }
        for (name, value) in object(&doc["group_counts"], "group counts")? {
            out.groups.insert(name, counts(&value)?);
        }
        for (name, by_bucket) in object(&doc["time_group_counts"]["columns"], "time group columns")? {
            let mut buckets = BTreeMap::new();
            for (start, value) in object(&by_bucket, "a column's buckets")? {
                buckets.insert(start_of(&start)?, counts(&value)?);
            }
            out.time_groups.insert(name, buckets);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60_000_000_000;

    fn counts(pairs: &[(&str, u64)], nulls: u64) -> ColumnCounts {
        ColumnCounts { values: pairs.iter().map(|(v, n)| (v.to_string(), *n)).collect(), nulls }
    }

    /// A file with `rows` rows in each of `hours`, all from one service.
    fn file(service: &str, hours: &[i64], rows: u64) -> FileSummary {
        let mut out = FileSummary { rows: rows * hours.len() as u64, ..Default::default() };
        let mut by_hour = BTreeMap::new();
        for &hour in hours {
            out.minutes.insert(hour * HOUR_NS + 5 * MINUTE, rows);
            by_hour.insert(hour * HOUR_NS, counts(&[(service, rows)], 0));
        }
        out.groups.insert("service_name".to_string(), by_hour);
        out
    }

    #[test]
    fn files_add_up() {
        let mut table = TableAggregates::default();
        table.merge(&TableAggregates::from_file(&file("api", &[10, 11], 100)));
        table.merge(&TableAggregates::from_file(&file("web", &[11], 7)));
        table.merge(&TableAggregates::from_file(&file("api", &[11], 1)));
        assert_eq!((table.rows, table.files), (208, 3));
        assert_eq!(table.time_buckets, BTreeMap::from([(10 * HOUR_NS, 100), (11 * HOUR_NS, 108)]));
        assert_eq!(table.groups["service_name"], counts(&[("api", 201), ("web", 7)], 0));
        assert_eq!(table.time_groups["service_name"][&(11 * HOUR_NS)], counts(&[("api", 101), ("web", 7)], 0));
        assert!(table.dropped_groups.is_empty() && table.dropped_time_groups.is_empty());
    }

    #[test]
    fn merging_is_the_same_in_either_order() {
        let a = TableAggregates::from_file(&file("api", &[1, 2, 3], 5));
        let b = TableAggregates::from_file(&file("web", &[3, 900], 2));
        let (mut ab, mut ba) = (a.clone(), b.clone());
        ab.merge(&b);
        ba.merge(&a);
        assert_eq!(ab, ba);
    }

    #[test]
    fn a_column_one_file_could_not_count_is_dropped_for_the_table() {
        let mut table = TableAggregates::from_file(&file("api", &[1], 5));
        let mut crowded = file("web", &[1], 5);
        crowded.groups.clear();
        crowded.overflowed.push("service_name".to_string());
        table.merge(&TableAggregates::from_file(&crowded));
        assert!(table.groups.is_empty() && table.time_groups.is_empty());
        assert!(table.dropped_groups.contains("service_name") && table.dropped_time_groups.contains("service_name"));
        // And it stays dropped.
        table.merge(&TableAggregates::from_file(&file("api", &[2], 5)));
        assert!(table.groups.is_empty());
        assert_eq!(table.rows, 15);
    }

    #[test]
    fn buckets_widen_instead_of_growing_without_bound() {
        let hours: Vec<i64> = (0..(TIME_BUCKET_CAP as i64 + 10)).collect();
        let table = TableAggregates::from_file(&file("api", &hours, 1));
        assert_eq!(table.time_width_ns, 2 * HOUR_NS);
        assert!(table.time_buckets.len() <= TIME_BUCKET_CAP);
        assert_eq!(table.time_buckets.values().sum::<u64>(), hours.len() as u64);
        // The crossed counts have a lower cap and widened further.
        assert_eq!(table.time_group_width_ns, 8 * HOUR_NS);
        let crossed = &table.time_groups["service_name"];
        assert!(crossed.len() <= TIME_GROUP_BUCKET_CAP);
        assert_eq!(crossed.values().map(|c| c.values["api"]).sum::<u64>(), hours.len() as u64);

        // Merging a narrow table into a widened one lands in the wide buckets.
        let mut wide = table.clone();
        wide.merge(&TableAggregates::from_file(&file("api", &[1], 1)));
        assert_eq!(wide.time_buckets[&0], 3);
    }

    #[test]
    fn too_many_values_drop_the_column() {
        let mut summary = FileSummary { rows: GROUP_VALUE_CAP as u64 + 1, ..Default::default() };
        let mut by_hour: BTreeMap<i64, ColumnCounts> = BTreeMap::new();
        // Spread over hours so no single bucket is over its own cap.
        for i in 0..=GROUP_VALUE_CAP {
            by_hour.entry((i % 8) as i64 * HOUR_NS).or_default().values.insert(format!("host-{i:05}"), 1);
        }
        summary.groups.insert("host.name".to_string(), by_hour);
        let table = TableAggregates::from_file(&summary);
        assert!(table.groups.is_empty());
        assert!(table.dropped_groups.contains("host.name"));
        // The crossed counts are under their caps and survive.
        assert!(table.time_groups.contains_key("host.name"));
    }

    /// A name of six hundred thousand bytes is counted, and two are not, in
    /// neither; in the crossed counts one stands once an hour, for as many
    /// hours as there is room for, and an ordinary column stays whatever it
    /// does.
    #[test]
    fn values_too_long_together_drop_the_column() {
        let long = "a".repeat(600_000);
        let table_of = |services: &[&str], hours: i64| {
            let mut table = TableAggregates::default();
            for service in services {
                let mut one = file(service, &(0..hours).collect::<Vec<_>>(), 2);
                one.groups.insert("host.name".to_string(), one.groups["service_name"].values().map(|counts| ColumnCounts { values: [("host".to_string(), 1)].into(), ..counts.clone() }).enumerate().map(|(hour, counts)| (hour as i64 * HOUR_NS, counts)).collect());
                table.merge(&TableAggregates::from_file(&one));
            }
            assert!(table.groups.contains_key("host.name") && table.time_groups.contains_key("host.name"));
            (table.groups.contains_key("service_name"), table.time_groups.contains_key("service_name"))
        };
        assert_eq!(table_of(&[&long, &long], 27), (true, true));
        assert_eq!(table_of(&[&long, &long], 28), (true, false));
        assert_eq!(table_of(&[&long, &long.replace('a', "b")], 1), (false, false));
    }

    #[test]
    fn round_trips_through_json() {
        let mut table = TableAggregates::from_file(&file("api", &[10, 11], 100));
        let mut other = file("web", &[11], 7);
        other.groups.get_mut("service_name").unwrap().get_mut(&(11 * HOUR_NS)).unwrap().nulls = 3;
        other.overflowed.push("host.name".to_string());
        table.merge(&TableAggregates::from_file(&other));
        let json = table.to_json(42, 7);
        assert_eq!(TableAggregates::from_json(&json).unwrap(), table);
        let doc: Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(doc["coverage"]["snapshot_id"], 42);
        assert_eq!(doc["group_counts"]["service_name"]["values"]["api"], 200);
        assert!(TableAggregates::from_json(b"{}").is_err());
    }
}
