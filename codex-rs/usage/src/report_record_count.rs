//! Recover the count of all records, including non-measurement events,
//! without opening historical rows when only the bounded append is clipped.
use duckdb::Connection;

use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::read_cancel::check;
use crate::review_accelerator::Selection;
use crate::review_projection::ReviewContributionFragment;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_storage::FOOTER_BUDGET;
use crate::review_storage::parquet_source;
use crate::review_storage::segment_path;

/// The caller has already checked complete contribution coverage, exact
/// identities, absence of corrections and a metadata-only single scope.
pub(super) fn in_window(
    reader: &UsageReader,
    range: TimeRange,
    filter: &UsageFilter,
    selected: &Selection,
    indexed_chat: Option<&Connection>,
) -> Result<Option<u64>> {
    let published = if selected.full_contribution_window() {
        0
    } else {
        let (Some(db), Some(thread), Some(tail)) = (
            indexed_chat,
            filter.thread_id.as_deref(),
            selected.bounded_contribution_tail(),
        ) else {
            return Ok(None);
        };
        let excluded = append_exclusions(db, reader, range, thread, tail);
        // An unavailable optional count selects the normal contribution
        // scan. An interrupted scan must instead cancel the whole request.
        check()?;
        let Some(excluded) = excluded else {
            return Ok(None);
        };
        excluded
    };
    // Both sides use the same journal, already reconciled with published IDs.
    let all = reader.totals(TimeRange::all(), filter)?.records;
    let journal = reader
        .records
        .iter()
        .filter(|row| filter.matches(row) && !range.contains_millis(row.effective_observed_at_ms()))
        .count() as u64;
    Ok(all
        .checked_sub(published)
        .and_then(|n| n.checked_sub(journal)))
}

fn append_exclusions(
    db: &Connection,
    reader: &UsageReader,
    range: TimeRange,
    thread: &str,
    tail: &[ReviewContributionFragment],
) -> Option<u64> {
    let mut files = Vec::with_capacity(tail.len());
    let mut bytes = FOOTER_BUDGET;
    for fragment in tail {
        check().ok()?;
        // A window starting at the raw admission cutoff proves uniqueness
        // only after it. Never subtract an older, possibly reused identity.
        if reader
            .manifest
            .raw_admission_cutoff_at_ms
            .is_some_and(|cutoff| fragment.min_observed_at_ms < cutoff)
        {
            return None;
        }
        let path = segment_path(&reader.root, &fragment.file).ok()?;
        bytes = bytes.checked_sub(path.metadata().ok()?.len())?;
        files.push(fragment.file.clone());
    }
    // Use the unpruned canonical append, including files wholly beyond
    // the end. Bound the full input before applying thread/time predicates.
    let source = parquet_source(&reader.root, &files).ok()?;
    let limit = REVIEW_PARTITION_SIZE + 1;
    let (rows, timed, excluded): (u64, u64, u64) = db
        .query_row(
            &format!(
                "SELECT count(*), count(observed_at_ms),
                        count(*) FILTER (WHERE thread_id = ?
                          AND (observed_at_ms < ? OR observed_at_ms >= ?))
                 FROM (SELECT thread_id, observed_at_ms FROM {source} LIMIT {limit})"
            ),
            duckdb::params![thread, range.start_ms(), range.end_ms()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .ok()?;
    (rows == timed && rows <= REVIEW_PARTITION_SIZE).then_some(excluded)
}
