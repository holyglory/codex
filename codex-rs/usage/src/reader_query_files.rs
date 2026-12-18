//! Select pinned files without duplicating segment names across membership shards.
use duckdb::Connection;

use super::parquet_source;
use super::query_error;
use super::quoted;
use crate::Result;
use crate::StorageError;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::review_storage::parquet_batches;

pub(crate) fn matching_files<'a>(
    connection: &Connection,
    reader: &'a UsageReader,
    range: TimeRange,
    filter: &UsageFilter,
) -> Result<Vec<&'a str>> {
    let (coarse_start, coarse_end) = range.coarse_seconds();
    if filter
        .thread_ids
        .as_ref()
        .is_some_and(std::collections::BTreeSet::is_empty)
    {
        return Ok(Vec::new());
    }
    let mut candidates = Vec::new();
    for (index, file) in reader.manifest.segment_files.iter().enumerate() {
        if index % 1024 == 0 {
            crate::read_cancel::check()?;
        }
        if range == TimeRange::all()
            || crate::detail_retention::segment_hour(file, "segment-").is_none_or(|hour| {
                hour >= coarse_start.saturating_sub(crate::HOUR_SECONDS - 1) && hour < coarse_end
            })
        {
            candidates.push(file.as_str());
        }
    }
    let membership_files = if reader.manifest.membership_files.is_empty() {
        reader.manifest.membership_file.as_slice()
    } else {
        &reader.manifest.membership_files
    };
    if !membership_files.is_empty()
        && (filter.repository_id.is_some()
            || filter.thread_id.is_some()
            || filter.account_id.is_some()
            || filter.thread_ids.is_some())
    {
        let oldest = candidates.iter().try_fold(u64::MAX, |oldest, file| {
            Some(oldest.min(crate::detail_retention::file_generation(file, "segment-")?))
        });
        // Borrow pinned names. The same segment can match several threads
        // and several membership groups; select it once across all of them.
        candidates.sort_unstable();
        candidates.dedup();
        let mut selected = vec![false; candidates.len()];
        let mut indexed = false;
        for chunk in membership_files.chunks(crate::review_storage::MAX_PARQUET_FILES) {
            crate::read_cancel::check()?;
            let group = chunk
                .iter()
                .filter(|file| {
                    oldest.is_none_or(|oldest| {
                        crate::detail_retention::file_generation(file, "membership-")
                            .is_none_or(|bound| bound >= oldest)
                    })
                })
                .map(String::as_str)
                .collect::<Vec<_>>();
            if !group.is_empty() {
                indexed = true;
                for file in indexed_files(connection, reader, range, filter, &group)? {
                    let pos = candidates.binary_search(&file.as_str()).map_err(|_| {
                        StorageError::InvalidData(
                            "membership refers to a segment outside the snapshot".into(),
                        )
                    })?;
                    selected[pos] = true;
                }
            }
        }
        if indexed {
            let mut position = 0;
            candidates.retain(|_| {
                let keep = selected[position];
                position += 1;
                keep
            });
        }
    }
    Ok(candidates)
}

pub(super) fn indexed_files(
    connection: &Connection,
    reader: &UsageReader,
    range: TimeRange,
    filter: &UsageFilter,
    membership_files: &[impl AsRef<str>],
) -> Result<Vec<String>> {
    let (coarse_start, coarse_end) = range.coarse_seconds();
    let dimension = filter
        .repository_id
        .as_deref()
        .map(|id| ("repository", id))
        .or_else(|| filter.thread_id.as_deref().map(|id| ("thread", id)))
        .or_else(|| filter.account_id.as_deref().map(|id| ("account", id)));
    let dimension_predicate = if let Some((kind, id)) = dimension {
        format!(
            "dimension_kind = {} AND dimension_id = {}",
            quoted(kind),
            quoted(id)
        )
    } else if let Some(threads) = &filter.thread_ids {
        format!(
            "dimension_kind = 'thread' AND dimension_id IN ({})",
            threads
                .iter()
                .map(|id| quoted(id))
                .collect::<Vec<_>>()
                .join(", ")
        )
    } else {
        unreachable!("an indexed dimension is required above")
    };
    let mut files = Vec::new();
    for batch in parquet_batches(&reader.root, membership_files, crate::read_cancel::check)? {
        crate::duckdb_connection::reset_external_file_cache(connection)?;
        let source = parquet_source(
            &reader.root.join("segments"),
            batch,
            &[
                ("dimension_kind", "VARCHAR"),
                ("dimension_id", "VARCHAR"),
                ("hour_start", "BIGINT"),
                ("segment_file", "VARCHAR"),
            ],
        )?;
        let query = format!(
            "SELECT DISTINCT segment_file FROM ({source}) WHERE {dimension_predicate} \
             AND hour_start >= ? AND hour_start < ?"
        );
        let mut statement = connection.prepare(&query).map_err(query_error)?;
        let rows = statement
            .query_map(
                duckdb::params![
                    coarse_start.saturating_sub(crate::HOUR_SECONDS - 1),
                    coarse_end
                ],
                |row| row.get::<_, String>(0),
            )
            .map_err(query_error)?;
        for row in rows {
            files.push(row.map_err(query_error)?);
        }
    }
    files.sort_unstable();
    files.dedup();
    Ok(files)
}
