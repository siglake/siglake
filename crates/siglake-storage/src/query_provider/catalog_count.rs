//! Read the smallest complete set of snapshot-wide file summaries for a count.
use super::FileTextPredicate;
use crate::field_filter::{coverage, FileCoverage};
use iceberg::arrow::ArrowReader;
use iceberg::scan::{catalog_families, FileScanTask};
use iceberg::table::Table;
use siglake_index::{
    frequent,
    positions::{phrases, presence, Predicate},
};

/// Consume proved file counts before requesting another family for the remaining files.
pub(super) async fn prepare(
    table: &Table,
    tasks: &mut Vec<FileScanTask>,
    column: &str,
    predicate: &FileTextPredicate,
    bypass: bool,
) -> Option<u64> {
    let (text, filters) = match predicate {
        FileTextPredicate::Positions(text) => (text, &[][..]),
        FileTextPredicate::FilteredPositions { text, filters } => (text, filters.as_slice()),
        FileTextPredicate::DefaultTerms { .. } => return Some(0),
    };
    if !tasks.iter().any(|t| {
        t.statistics_blobs.iter().any(|b| {
            b.properties
                .contains_key(siglake_index::catalog_family::SOURCE)
        })
    }) {
        return Some(0);
    }
    let phrase_with_terms = match text {
        Predicate::And(a, b) | Predicate::Or(a, b) => matches!(
            (a.as_ref(), b.as_ref()),
            (Predicate::Phrase(_), Predicate::All(_) | Predicate::Any(_))
                | (Predicate::All(_) | Predicate::Any(_), Predicate::Phrase(_))
        ),
        _ => false,
    };
    // A union needs the independent word count as well as its overlap with the phrase.
    if phrase_with_terms
        && matches!(text, Predicate::Or(..))
        && phrases::enabled()
        && frequent::enabled()
    {
        catalog_families::attach(table, tasks, &[frequent::PROPERTY], bypass).await;
    }
    let preferred: &[&str] = match text {
        Predicate::Any(terms) if terms.len() > 1 => {
            &[presence::sparse::PROPERTY, presence::PROPERTY]
        }
        Predicate::AndNot(..) => &[presence::PROPERTY, presence::sparse::PROPERTY],
        Predicate::Phrase(_) => &[phrases::PROPERTY],
        _ if phrase_with_terms => &[phrases::PROPERTY],
        _ => &[],
    };
    let mut total = 0u64;
    for &family in preferred {
        let enabled = match family {
            presence::sparse::PROPERTY => presence::sparse::enabled(),
            presence::PROPERTY => presence::enabled(),
            phrases::PROPERTY => phrases::enabled(),
            _ => false,
        };
        if !enabled {
            continue;
        }
        catalog_families::attach(table, tasks, &[family], bypass).await;
        let mut unresolved = Vec::new();
        for task in tasks.drain(..) {
            let count = match coverage(&task, filters) {
                Some(FileCoverage::All) => {
                    ArrowReader::catalog_position_count(&task, column, text, family)
                }
                Some(FileCoverage::Empty) => Some(0),
                _ => None,
            };
            if let Some(n) = count {
                total = total.checked_add(n)?
            } else {
                unresolved.push(task)
            }
        }
        *tasks = unresolved;
        if tasks.is_empty() {
            return Some(total);
        }
    }
    let mut families = vec![frequent::PROPERTY];
    match text {
        Predicate::All(terms) | Predicate::Any(terms) if terms.len() == 1 => {}
        Predicate::All(_)
        | Predicate::Any(_)
        | Predicate::And(..)
        | Predicate::Or(..)
        | Predicate::AndNot(..) => {
            families.extend([presence::PROPERTY, presence::sparse::PROPERTY]);
        }
        _ => {}
    }
    if !filters.is_empty() {
        if filters
            .iter()
            .any(|f| matches!(f, crate::FieldFilter::Utf8Equals { .. }))
        {
            families.push(frequent::facets::PROPERTY)
        }
        if matches!(text, Predicate::Phrase(_)) {
            families.push(phrases::GROUPS_PROPERTY)
        }
    }
    catalog_families::attach(table, tasks, &families, bypass).await;
    Some(total)
}
