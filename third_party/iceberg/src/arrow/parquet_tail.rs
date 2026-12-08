//! File-relative suffix lengths for prefetching a Parquet footer and page indexes.
use parquet::file::metadata::ParquetMetaData;

use crate::scan::FileScanTask;

/// Statistics catalog property bound to an immutable data file.
pub const PROPERTY: &str = "siglake.parquet-tail.v1";

/// File size and smallest suffix containing each requested metadata section.
#[derive(Clone, Copy, Debug)]
pub struct Extents {
    size: u64,
    footer: u64,
    offsets: u64,
    columns: u64,
}

impl Extents {
    pub(crate) fn from_footer(
        trailer: [u8; 8],
        size: u64,
        metadata: &ParquetMetaData,
    ) -> Option<Self> {
        if &trailer[4..] != b"PAR1" {
            return None;
        }
        let footer = u64::from(u32::from_le_bytes(trailer[..4].try_into().ok()?)) + 8;
        if footer <= 8 || footer > size {
            return None;
        }
        let mut extents = Self {
            size,
            footer,
            offsets: footer,
            columns: footer,
        };
        for column in metadata
            .row_groups()
            .iter()
            .flat_map(|group| group.columns())
        {
            if let Some(start) = column.offset_index_offset() {
                extents.offsets = extents
                    .offsets
                    .max(size.checked_sub(u64::try_from(start).ok()?)?);
            }
            if let Some(start) = column.column_index_offset() {
                extents.columns = extents
                    .columns
                    .max(size.checked_sub(u64::try_from(start).ok()?)?);
            }
        }
        Some(extents)
    }

    /// Compact representation stored with the catalog's existing source-file binding.
    pub fn encode(&self) -> String {
        format!(
            "{},{},{},{}",
            self.size, self.footer, self.offsets, self.columns
        )
    }
}

fn decode(text: &str, size: u64, need_offsets: bool, need_columns: bool) -> Option<usize> {
    if text.len() > 83 {
        return None;
    }
    let mut numbers = text.split(',').map(str::parse::<u64>);
    let bound = numbers.next()?.ok()?;
    let footer = numbers.next()?.ok()?;
    let offsets = numbers.next()?.ok()?;
    let columns = numbers.next()?.ok()?;
    if numbers.next().is_some()
        || bound != size
        || footer <= 8
        || footer > size
        || !(footer..=size).contains(&offsets)
        || !(footer..=size).contains(&columns)
    {
        return None;
    }
    let with_offsets = if need_offsets { offsets } else { footer };
    usize::try_from(if need_columns {
        with_offsets.max(columns)
    } else {
        with_offsets
    })
    .ok()
}

pub(crate) fn hint(task: &FileScanTask, offsets: bool, columns: bool) -> Option<usize> {
    task.statistics_blobs.iter().find_map(|reference| {
        if reference.properties.get("data_file")? != task.data_file_path() {
            return None;
        }
        decode(
            reference.properties.get(PROPERTY)?,
            task.file_size_in_bytes,
            offsets,
            columns,
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suffix_includes_only_requested_indexes_and_requires_matching_file_size() {
        let value = "4096,100,160,350";
        assert_eq!(decode(value, 4096, false, false), Some(100));
        assert_eq!(decode(value, 4096, true, false), Some(160));
        assert_eq!(decode(value, 4096, false, true), Some(350));
        assert_eq!(decode(value, 4096, true, true), Some(350));
        assert_eq!(decode(value, 4095, true, true), None);
        for invalid in [
            "4096,8,100,100",
            "4096,99,98,100",
            "4096,99,100,4097",
            "4096,99,100,100,",
        ] {
            assert_eq!(decode(invalid, 4096, false, false), None);
        }
    }
}
