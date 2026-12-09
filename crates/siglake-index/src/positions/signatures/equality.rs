//! Per-value physical representatives for the same ranked word sequences.
use super::{Members, EXAMPLES, PATTERNS};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

const MAX_VALUES: usize = 128;
const MAX_EXTRA: usize = 131072;
const MAX_GROUP_ROWS: usize = 1048576;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Partition {
    field: i32,
    values: Vec<String>,
    patterns: Vec<Pattern>,
}

#[derive(Clone, Serialize, Deserialize)]
enum Pattern {
    One(u8),
    Mixed(BTreeMap<u8, Members>),
}

#[derive(Clone)]
pub(super) struct Builder {
    partition: Partition,
    codes: HashMap<String, u8>,
    pending: Vec<u8>,
    extra: usize,
}

impl Builder {
    pub(super) fn new(field: i32) -> Self {
        Self {
            partition: Partition {
                field,
                values: vec![],
                patterns: vec![],
            },
            codes: HashMap::new(),
            pending: vec![],
            extra: 0,
        }
    }

    pub(super) fn append<'a>(
        &mut self,
        values: impl Iterator<Item = Option<&'a str>>,
    ) -> Option<()> {
        for value in values {
            if self.pending.len() == MAX_GROUP_ROWS {
                return None;
            }
            let code = match value {
                None => 0,
                Some(s) => {
                    if let Some(code) = self.codes.get(s) {
                        *code
                    } else {
                        if s.len() > 256 || self.codes.len() == MAX_VALUES {
                            return None;
                        }
                        let next = (self.codes.len() + 1) as u8;
                        self.codes.insert(s.to_owned(), next);
                        self.partition.values.push(s.to_owned());
                        next
                    }
                }
            };
            self.pending.push(code);
        }
        Some(())
    }

    pub(super) fn observe(
        &mut self,
        id: usize,
        physical: u32,
        row: u64,
        prior: &Members,
    ) -> Option<()> {
        let code = *self.pending.get(physical as usize)?;
        let patterns = &mut self.partition.patterns;
        while patterns.len() <= id {
            patterns.push(Pattern::One(u8::MAX));
        }
        let pattern = patterns.get_mut(id)?;
        if let Pattern::One(old) = pattern {
            if *old == u8::MAX && prior.count == 0 {
                *old = code;
            }
            if *old == code {
                return Some(());
            }
            let initial = Members {
                count: prior.count,
                examples: prior.examples.clone(),
            };
            self.extra += initial.examples.len();
            *pattern = Pattern::Mixed(BTreeMap::from([(*old, initial)]));
        }
        let Pattern::Mixed(buckets) = pattern else {
            return None;
        };
        let bucket = buckets.entry(code).or_default();
        bucket.count += 1;
        if bucket.examples.len() < EXAMPLES {
            bucket.examples.push(row);
            self.extra += 1;
        }
        (self.extra <= MAX_EXTRA).then_some(())
    }

    pub(super) fn end_group(&mut self, n: u32) -> Option<()> {
        if self.pending.len() != n as usize {
            return None;
        }
        self.pending.clear();
        Some(())
    }

    pub(super) fn finish(self) -> Option<Partition> {
        self.pending.is_empty().then_some(self.partition)
    }
}

impl Partition {
    pub(super) fn dimension(&self) -> (i32, &[String]) {
        (self.field, &self.values)
    }

    pub(super) fn visit_values(&self, pattern: usize, mut visit: impl FnMut(usize)) -> Option<()> {
        let mut take = |code: u8| {
            if let Some(i) = code.checked_sub(1) {
                visit(usize::from(i));
            }
        };
        match self.patterns.get(pattern)? {
            Pattern::One(code) => take(*code),
            Pattern::Mixed(buckets) => {
                for &code in buckets.keys() {
                    take(code);
                }
            }
        }
        Some(())
    }

    pub(super) fn code(&self, field: i32, value: &str) -> Option<Option<u8>> {
        (field == self.field).then(|| {
            self.values
                .iter()
                .position(|s| s == value)
                .map(|i| (i + 1) as u8)
        })
    }
    pub(super) fn examples<'a>(
        &'a self,
        id: usize,
        code: u8,
        original: &'a Members,
    ) -> Option<&'a [u64]> {
        Some(match self.patterns.get(id)? {
            Pattern::One(value) if *value == code => &original.examples,
            Pattern::One(_) => &[],
            Pattern::Mixed(buckets) => buckets
                .get(&code)
                .map_or(&[][..], |m| m.examples.as_slice()),
        })
    }

    pub(super) fn valid(&self, rows: u64, entries: &[(Vec<u16>, Members)]) -> bool {
        if self.field <= 0
            || self.values.len() > MAX_VALUES
            || self.values.iter().any(|s| s.len() > 256)
            || self.values.iter().collect::<HashSet<_>>().len() != self.values.len()
            || self.patterns.len() != entries.len()
            || entries.len() > PATTERNS
        {
            return false;
        }
        let mut all = Vec::new();
        for (p, (_, original)) in self.patterns.iter().zip(entries) {
            if let Pattern::One(code) = p {
                if usize::from(*code) > self.values.len() {
                    return false;
                }
                all.extend_from_slice(&original.examples);
                continue;
            }
            let Pattern::Mixed(buckets) = p else {
                return false;
            };
            if buckets.len() < 2 || buckets.len() > self.values.len() + 1 {
                return false;
            }
            let start = all.len();
            let mut count = 0u64;
            for (&value, m) in buckets {
                if value as usize > self.values.len()
                    || m.count == 0
                    || m.examples.len() as u64 != m.count.min(EXAMPLES as u64)
                    || m.examples.windows(2).any(|s| s[0] >= s[1])
                    || m.examples.last().is_none_or(|&r| r >= rows)
                {
                    return false;
                }
                let Some(n) = count.checked_add(m.count) else {
                    return false;
                };
                count = n;
                all.extend_from_slice(&m.examples);
            }
            all[start..].sort_unstable();
            if count != original.count || !all[start..].starts_with(&original.examples) {
                return false;
            }
        }
        all.sort_unstable();
        !all.windows(2).any(|v| v[0] == v[1])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_late_second_value_retains_every_earliest_physical_tie() {
        let mut builder = Builder::new(7);
        let mut original = Members::default();
        for (start, value) in [(0, Some("a")), (200, Some("b")), (400, None)] {
            builder.append(std::iter::repeat_n(value, 200)).unwrap();
            for idx in 0..200 {
                let row = start + u64::from(idx);
                builder.observe(0, idx, row, &original).unwrap();
                if original.examples.len() < EXAMPLES {
                    original.examples.push(row);
                }
                original.count += 1;
            }
            builder.end_group(200).unwrap();
        }
        let mut part = builder.finish().unwrap();
        let entries = vec![(vec![1], original)];
        assert!(part.valid(600, &entries));
        assert_eq!(part.code(8, "b"), None);
        assert_eq!(part.code(7, "missing"), Some(None));
        let code = part.code(7, "b").unwrap().unwrap();
        assert_eq!(
            part.examples(0, code, &entries[0].1).unwrap(),
            (200..328).collect::<Vec<_>>()
        );
        assert_eq!(
            part.examples(0, 0, &entries[0].1).unwrap(),
            (400..528).collect::<Vec<_>>()
        );
        let Pattern::Mixed(buckets) = &mut part.patterns[0] else {
            panic!()
        };
        buckets.get_mut(&code).unwrap().examples[0] = 0;
        assert!(!part.valid(600, &entries));
    }
}
