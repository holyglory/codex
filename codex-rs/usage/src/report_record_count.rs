//! Recover the count of all records, including non-measurement events.
//! Use lifetime totals when possible. For a clipped window count the chats'
//! indexed timestamps or project those two columns from the immutable runs.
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

/// One admission for binding the raw append after the primary read has
/// verified IDs and counts. A failed or cancelled primary drops the sender.
pub(crate) struct AppendAdmission(std::sync::mpsc::Receiver<()>);

impl AppendAdmission {
    pub(crate) fn wait(self) -> Result<()> {
        let ready = self.0.recv();
        check()?;
        ready.map_err(|_| crate::review_state::invalid("unverified contribution append"))
    }
}

/// The sibling may reduce bounded immutable blocks immediately. No result,
/// even one without any append, survives a missing proof or count.
pub(crate) fn read_with_count<T: Send>(
    db: &Connection,
    verify: impl FnOnce() -> Result<(bool, Option<u64>)>,
    read: impl FnOnce(&Connection, AppendAdmission) -> Result<T> + Send,
) -> Result<(bool, Option<u64>, Option<T>)> {
    let (admit, ready) = std::sync::mpsc::channel();
    let ((exact, count), prepared) = crate::read_cancel::parallel(
        db,
        move || {
            let (exact, count) = verify()?;
            if exact && count.is_some() {
                let _ = admit.send(());
            }
            Ok((exact, count))
        },
        move |worker| read(worker, AppendAdmission(ready)),
    )?;
    let count = count.filter(|_| exact);
    Ok((exact, count, count.map(|_| prepared)))
}

/// The caller has already checked complete contribution coverage, exact
/// identities, absence of corrections and a metadata-only scope.
pub(crate) fn in_window(
    reader: &UsageReader,
    range: TimeRange,
    filter: &UsageFilter,
    selected: &Selection,
    indexed_chat: Option<(&Connection, &[String])>,
) -> Result<Option<u64>> {
    // The pinned journal has already been reconciled with published IDs.
    // Its effective timestamp is also used to build the SQL contribution.
    let journal = |part| {
        let inside = matches!(part, WindowPart::Inside);
        reader
            .records
            .iter()
            .filter(|row| {
                filter.matches(row)
                    && range.contains_millis(row.effective_observed_at_ms()) == inside
            })
            .count() as u64
    };
    let published = if selected.full_contribution_window() {
        0
    } else {
        let Some((db, files)) = indexed_chat else {
            return Ok(None);
        };
        if let Some((runs, tail)) = selected.clipped_contribution_sources(files) {
            let included = projected_count(db, reader, range, filter, selected, runs, tail);
            check()?;
            return Ok(included.and_then(|n| n.checked_add(journal(WindowPart::Inside))));
        }
        let Some(tail) = selected.bounded_contribution_tail() else {
            return Ok(None);
        };
        let excluded = append_count(db, reader, range, filter, tail, WindowPart::Outside);
        // An unavailable optional count selects the normal contribution
        // scan. An interrupted scan must instead cancel the whole request.
        check()?;
        let Some(excluded) = excluded else {
            return Ok(None);
        };
        excluded
    };
    let all = reader.totals(TimeRange::all(), filter)?.records;
    Ok(all
        .checked_sub(published)
        .and_then(|n| n.checked_sub(journal(WindowPart::Outside))))
}

/// The caller's ID proof can be specific to the requested window. Count
/// directly inside it, without subtracting older, potentially reused IDs.
fn projected_count(
    db: &Connection,
    reader: &UsageReader,
    range: TimeRange,
    filter: &UsageFilter,
    selected: &Selection,
    runs: &[String],
    tail: &[ReviewContributionFragment],
) -> Option<u64> {
    let scope = super::timeline::Scope::select(reader, filter)?;
    let profile = crate::report::ReportProfile::preparation();
    let fresh = profile
        .stage("scoped_append_count", || {
            Ok(if let Some(members) = &filter.thread_ids {
                selected.count_tree_append(&reader.root, range, members)
            } else {
                append_count(db, reader, range, filter, tail, WindowPart::Inside)
            })
        })
        .ok()??;
    let indexed = profile
        .stage("scoped_timestamp_count", || {
            Ok(selected.count_observations(
                &reader.root,
                range,
                scope.thread,
                filter.thread_ids.as_ref(),
                runs,
            ))
        })
        .ok()?;
    if let Some(rows) = indexed {
        return rows.checked_add(fresh);
    }
    if !selected.can_project_count {
        return None;
    }
    check().ok()?;
    // The pinned runs share one validated schema. Push both predicates
    // through the projection so Parquet can skip unrelated row groups.
    let source = crate::reader_query::parquet_source(
        &reader.root.join("segments"),
        runs,
        &[("thread_id", "VARCHAR"), ("observed_at_ms", "BIGINT")],
    )
    .ok()?;
    check().ok()?;
    let predicate = super::dimension_predicate(filter);
    let rows: u64 = profile
        .stage("scoped_parquet_count", || {
            db.query_row(
                &format!(
                    "SELECT count(*) FROM ({source}) AS r
                 WHERE ({predicate}) AND observed_at_ms >= ? AND observed_at_ms < ?"
                ),
                duckdb::params![range.start_ms(), range.end_ms()],
                |row| row.get(0),
            )
            .map_err(crate::review_storage::query_error)
        })
        .ok()?;
    rows.checked_add(fresh)
}

enum WindowPart {
    Inside,
    Outside,
}

fn append_count(
    db: &Connection,
    reader: &UsageReader,
    range: TimeRange,
    filter: &UsageFilter,
    tail: &[ReviewContributionFragment],
    part: WindowPart,
) -> Option<u64> {
    if tail.is_empty() {
        return Some(0);
    }
    let mut files = Vec::with_capacity(tail.len());
    let mut bytes = FOOTER_BUDGET;
    for fragment in tail {
        check().ok()?;
        // A window starting at the raw admission cutoff proves uniqueness
        // only after it. Never subtract an older, possibly reused identity.
        if matches!(part, WindowPart::Outside)
            && reader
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
    let scope = super::dimension_predicate(filter);
    let predicate = match part {
        WindowPart::Inside => "observed_at_ms >= ? AND observed_at_ms < ?",
        WindowPart::Outside => "observed_at_ms < ? OR observed_at_ms >= ?",
    };
    check().ok()?;
    let (rows, timed, count): (u64, u64, u64) = db
        .query_row(
            &format!(
                "SELECT count(*), count(observed_at_ms),
                        count(*) FILTER (WHERE ({scope}) AND ({predicate}))
                 FROM (SELECT thread_id, observed_at_ms FROM {source} LIMIT {limit}) AS r"
            ),
            duckdb::params![range.start_ms(), range.end_ms()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .ok()?;
    (rows == timed && rows <= REVIEW_PARTITION_SIZE).then_some(count)
}
