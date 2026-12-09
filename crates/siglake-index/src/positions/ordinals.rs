//! Compact row boundaries for groups whose longest row would dominate the posting domain.
use super::classes::{Frame, MAX_GROUP_ROWS};
use crate::segmented::RangeSource;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) struct PackedRows {
    pub(super) span: u32,
    pub(super) lengths: Frame,
}

/// Exclusive ends in posting order. Adjacent equal ends represent empty rows.
#[derive(Debug)]
pub(crate) struct RowEnds(Vec<u32>);

impl RowEnds {
    pub(super) fn new(lengths: impl Iterator<Item = u32>) -> Option<Self> {
        let mut total = 0u32;
        let ends = lengths
            .map(|length| {
                total = total.checked_add(length)?;
                Some(total)
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self(ends))
    }

    pub(crate) fn span(&self) -> u32 {
        self.0.last().copied().unwrap_or(0)
    }

    fn start(&self, row: usize) -> u32 {
        if row == 0 {
            0
        } else {
            self.0[row - 1]
        }
    }

    pub(super) fn ordinal(&self, row: u32, pos: u32) -> u32 {
        self.start(row as usize) + pos
    }

    pub(super) fn length(&self, row: usize) -> Option<u32> {
        Some(*self.0.get(row)? - self.start(row))
    }

    pub(super) fn lengths(&self) -> Vec<u32> {
        (0..self.0.len())
            .map(|i| self.0[i] - self.start(i))
            .collect()
    }

    pub(super) fn expand(&self, classes: &[u32]) -> Option<Self> {
        let mut total = 0u32;
        let ends = classes
            .iter()
            .map(|&c| {
                total = total.checked_add(self.length(c as usize)?)?;
                Some(total)
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self(ends))
    }
}

impl PackedRows {
    pub(super) fn read<S: RangeSource>(
        self,
        source: &S,
        rows: u32,
        stride: u32,
    ) -> Option<RowEnds> {
        let lengths = self.lengths.read(source, rows)?;
        if lengths.iter().copied().max().unwrap_or(0).max(1) != stride {
            return None;
        }
        let ends = RowEnds::new(lengths.into_iter())?;
        (ends.span() == self.span).then_some(ends)
    }
}

/// Preserve ordinary stride-encoded groups. Charge wide groups for actual
/// tokens when padding would consume most of the 32-bit file address space.
pub(super) fn group_domain(
    lengths: &[u32],
    stride: u32,
    file_start: u32,
) -> Option<(u32, Option<RowEnds>)> {
    let rows = u32::try_from(lengths.len()).ok()?;
    let padded = u64::from(rows) * u64::from(stride);
    let available = u64::from(u32::MAX - file_start);
    // Keep the historical encoding while at least half of the file ordinal
    // space remains. Beyond that point avoid large reservations for padding.
    if u64::from(file_start) + padded <= u64::from(u32::MAX) / 2 {
        return Some((padded as u32, None));
    }
    let actual: u64 = lengths.iter().map(|&n| u64::from(n)).sum();
    if padded <= available && (padded <= actual.saturating_mul(2) || rows > MAX_GROUP_ROWS) {
        return Some((padded as u32, None));
    }
    if actual > available || rows > MAX_GROUP_ROWS {
        return None;
    }
    let ends = RowEnds::new(lengths.iter().copied())?;
    Some((ends.span(), Some(ends)))
}

/// Return the row and its inclusive word bounds. Empty rows never own a point.
pub(crate) fn bounds(point: u32, stride: u32, ends: Option<&RowEnds>) -> Option<(u32, u32, u32)> {
    if let Some(ends) = ends {
        let row = ends.0.partition_point(|&end| end <= point);
        let end = ends.0.get(row)?.checked_sub(1)?;
        return Some((row as u32, ends.start(row), end));
    }
    let row = point.checked_div(stride)?;
    let start = row * stride;
    Some((row, start, start.checked_add(stride - 1)?))
}
