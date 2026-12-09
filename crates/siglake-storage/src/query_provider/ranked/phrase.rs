use super::*;
use arrow::array::{Array, StringArray};

/// Verify bounded representatives with the original projected text. The strongest
/// unexamined row must be unable to displace either cutoff, including physical ties.
pub(super) async fn verify_projected_phrase(
    summary: &siglake_index::positions::signatures::Signatures,
    covered: &BoundProjection,
    request: &RankingRequest<'_>,
    file: usize,
    cutoff: Option<Hit>,
) -> Option<(Vec<Hit>, Option<ProjectionRows>)> {
    let RankingRequest {
        column,
        query,
        corpus,
        k,
        fields,
        ..
    } = *request;
    let RankQuery::Phrase(words) = query else {
        return None;
    };
    if fields.field_with_name(column).ok()?.data_type() != &DataType::Utf8 {
        return None;
    }
    let (mut possible, unseen) = summary.phrase_probe(query, corpus, file, k)?;
    possible.retain(|hit| cutoff.is_none_or(|cut| *hit > cut));
    if possible.is_empty() {
        return (unseen <= cutoff).then_some((vec![], None));
    }
    possible.sort_unstable_by_key(|h| h.row);
    let ordinals: Vec<_> = possible.iter().map(|h| h.row).collect();
    let slots = summary.projection_addresses(&ordinals)?;
    let addresses: Vec<_> = ordinals.iter().copied().zip(slots).collect();
    let batch = covered.rows(fields, &addresses).await?;
    let texts = batch
        .column_by_name(column)?
        .as_any()
        .downcast_ref::<StringArray>()?;
    let phrase = siglake_bloom::full_text::Phrase::new(&words.join(" "))?;
    if phrase.terms() != words {
        return None;
    }
    let mut top = TopK::new(k);
    for (index, upper) in possible.into_iter().enumerate() {
        if texts.is_null(index) {
            continue;
        }
        let frequency = u32::try_from(phrase.frequency(texts.value(index))).ok()?;
        if frequency == 0 {
            continue;
        }
        // At bounded sequence lengths the score ceiling is the exact fixed-length score.
        if frequency > 65_535 {
            return None;
        }
        let score = query.score_ceiling(corpus, false, &|_| frequency)?;
        if score > upper.score {
            return None;
        }
        top.offer(Hit { score, ..upper });
    }
    if unseen > cutoff.max(top.cutoff()) {
        return None;
    }
    let indices = ordinals.into_iter().zip(0u32..).collect();
    Some((
        top.into_sorted(),
        Some(ProjectionRows::Verified(batch, indices)),
    ))
}
