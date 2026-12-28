//! Route explicit late-token operation IDs in bounded batches. The packed
//! path decodes only a few rows. Larger selections stay in SQL.
use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;

use duckdb::Connection;

use crate::Result;
use crate::global_review_cancel::GlobalReviewCancellation;
use crate::operation_id_index;
use crate::reader_query::parquet_source;
use crate::reader_query::query_error;
use crate::report_query::Materialization;
use crate::report_query::sql_columns;
use crate::review_accelerator::Selection;
use crate::review_projection::OperationLookup;
use crate::review_projection::ReviewPartition;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_projection::find_addresses;
use crate::review_projection::load_review_operations_checked;
use crate::review_projection::resolve_operations;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_state::ReviewOperation;
use crate::review_state::invalid;
use crate::review_storage::OPERATION_COLUMNS;
use crate::review_storage::parquet_batches;

// Exact runs are opened once per batch. Bound both the number of hash keys
// and their total text, even for unusually long IDs. The legacy fallback
// embeds the keys in SQL, so keep its smaller statement limit.
const MAX_INDEX_KEYS: u64 = 16_384;
const MAX_KEY_BYTES: u64 = 8 << 20;
const MAX_SQL_KEYS: u64 = 256;

fn operation_partitions(descriptor: &ReviewProjectionDescriptor) -> BTreeMap<u64, ReviewPartition> {
    descriptor
        .partitions
        .iter()
        .cloned()
        .map(|partition| (partition.partition, partition))
        .collect()
}

/// One small batch from the packed reader. Require the exact index so a
/// speculative lookup can never open the whole address inventory.
pub(super) fn packed(
    root: &Path,
    descriptor: &ReviewProjectionDescriptor,
    connection: &Connection,
    ids: Vec<String>,
    candidates: &BTreeSet<u64>,
) -> Result<Option<Vec<ReviewOperation>>> {
    const MAX_REFERENCES: usize = 8;
    const MAX_FILES: usize = 4;
    if descriptor.operation_id_index_file.is_none()
        || ids.len() > MAX_REFERENCES
        || ids.iter().map(String::len).sum::<usize>() > 64 << 10
    {
        return Ok(None);
    }
    let check = crate::read_cancel::check;
    check()?;
    let ids = ids.into_iter().collect();
    let Some(mut index) = operation_id_index::load(root, descriptor)? else {
        return Ok(None);
    };
    // Validate the entire pinned descriptor first. A merge can span gaps
    // and overlap other runs, so probe every intersecting run, even after
    // an exact hit. Only verified negative groups may exclude a partition.
    index.runs.retain(|entry| {
        let first = (entry.run.min_sequence - 1) / REVIEW_PARTITION_SIZE;
        let last = (entry.run.max_sequence - 1) / REVIEW_PARTITION_SIZE;
        candidates.range(first..=last).next().is_some()
    });
    let partitions = operation_partitions(descriptor);
    let addresses = operation_id_index::find_addresses(root, &index, &partitions, &ids)?;
    // A compact collision, stale source or contradictory range cannot
    // establish absence. Retry the original exact lookup on the same pins
    // without forcing the timeline and measurement folds back through SQL.
    let lookup = if addresses.len() != ids.len()
        || addresses
            .values()
            .any(|first| !candidates.contains(&((first - 1) / REVIEW_PARTITION_SIZE)))
    {
        resolve_operations(
            root, descriptor, &ids, /*parquet_fallback*/ None, check,
        )?
    } else {
        OperationLookup::from_addresses(&partitions, addresses)
    };
    if lookup.files.len() > MAX_FILES {
        return Ok(None);
    }
    load_review_operations_checked(root, lookup, connection, check).map(Some)
}

/// Return true only if the selected operation rows already cover every
/// live address and the full scoped journal overlay.
pub(super) fn populate(
    root: &Path,
    descriptor: &ReviewProjectionDescriptor,
    clustered: Option<&Selection>,
    connection: &Connection,
    materialization: Materialization,
    new_canonical_states: Option<usize>,
    cancellation: Option<&GlobalReviewCancellation>,
) -> Result<bool> {
    let check =
        || cancellation.map_or_else(crate::read_cancel::check, GlobalReviewCancellation::check);
    let check_stage = || {
        cancellation.map_or_else(
            crate::read_cancel::check,
            GlobalReviewCancellation::check_stage,
        )
    };
    let table = materialization.table();
    check_stage()?;
    // On the canonical path every journal replacement removes its old
    // address before the filter is applied. Only new IDs raise the upper
    // bound. Equality proves that neither scope nor interval clipped a row.
    let covered = if let Some(new_states) = new_canonical_states {
        let expected = descriptor
            .partitions
            .iter()
            .try_fold(new_states as u64, |n, p| {
                n.checked_add(u64::from(p.operation_count))
                    .ok_or_else(|| invalid("operation count overflow"))
            })?;
        let actual: u64 = connection
            .query_row("SELECT count(*) FROM selected_operations", [], |row| {
                row.get(0)
            })
            .map_err(query_error)?;
        actual == expected
    } else {
        false
    };
    let references = if covered {
        "SELECT NULL::VARCHAR AS operation_id WHERE false".to_owned()
    } else {
        format!(
            "SELECT operation_id FROM (SELECT DISTINCT operation_id FROM selected_contributions \
             WHERE operation_id IS NOT NULL AND work_native_project_id IS NULL AND ({})) \
             ANTI JOIN selected_operations USING (operation_id)",
            crate::review_aggregate::TOKEN_PREDICATE,
        )
    };
    connection
        .execute_batch(&format!(
            "CREATE {table} work_operation_references AS \
             SELECT operation_id, row_number() OVER ()::UBIGINT reference_position FROM ({references})"
        ))
        .map_err(query_error)?;
    check()?;
    connection
        .execute_batch(&format!(
            "CREATE {table} work_operation_addresses \
        (operation_id VARCHAR PRIMARY KEY, first_sequence UBIGINT NOT NULL)"
        ))
        .map_err(query_error)?;
    if covered {
        return Ok(true);
    }
    let (count, longest): (u64, u64) = connection
        .query_row(
            "SELECT count(*), COALESCE(max(octet_length(encode(operation_id))), 0) \
             FROM work_operation_references",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(query_error)?;
    if count == 0 {
        return Ok(false);
    }
    let partitions = OnceCell::new();
    let index = operation_id_index::load(root, descriptor)?;
    let filter = clustered.and_then(|selected| selected.operation_filter(root, descriptor));
    let limit = if index.is_some() {
        MAX_INDEX_KEYS
    } else {
        MAX_SQL_KEYS
    };
    let batch_size = (MAX_KEY_BYTES / longest.max(1)).clamp(1, limit);
    let mut files = BTreeSet::new();
    let mut after = 0_u64;
    let mut probed = 0;
    let mut matched = 0;
    while after < count {
        check()?;
        let end = after.saturating_add(batch_size).min(count);
        let mut statement = connection
            .prepare(&format!(
                "SELECT operation_id FROM work_operation_references \
             WHERE reference_position > {after} AND reference_position <= {end}"
            ))
            .map_err(query_error)?;
        let mut ids = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(query_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(query_error)?;
        if ids.len() as u64 != end - after {
            return Err(invalid("incomplete operation reference batch"));
        }
        after = end;
        if let Some(filter) = &filter {
            filter.retain_candidates(&mut ids);
        }
        if ids.is_empty() {
            continue;
        }
        check()?;
        probed += ids.len();
        let partitions = partitions.get_or_init(|| operation_partitions(descriptor));
        let addresses = find_addresses(root, partitions, ids, index.as_ref(), connection, check)?;
        matched += addresses.len();
        if !addresses.is_empty() {
            check()?;
            let mut appender = connection
                .appender("work_operation_addresses")
                .map_err(query_error)?;
            for (id, first) in addresses {
                files.insert(
                    partitions[&((first - 1) / REVIEW_PARTITION_SIZE)]
                        .file
                        .clone(),
                );
                appender
                    .append_row(duckdb::params![id, first])
                    .map_err(query_error)?;
            }
            appender.flush().map_err(query_error)?;
        }
    }
    if std::env::var_os("CODEX_USAGE_PROFILE_REPORT").is_some_and(|value| value == "1") {
        eprintln!(
            "usage-report-stage {}",
            serde_json::json!({"stage":"operation_reference_counts","references":count,
                "probed":probed,"matched":matched,"batches":count.div_ceil(batch_size),"partitions":files.len()})
        );
    }
    if files.is_empty() {
        return Ok(false);
    }
    let files = files.into_iter().collect::<Vec<_>>();
    // Late token links are only known after the SQL anti-join. Even when
    // clustered runs covered the scan, these lookups read canonical states.
    if let Some(cancellation) = cancellation
        && !crate::global_review_store::footers_ready(root, &files, cancellation)?
    {
        return Err(invalid("operation lookup exceeds analytics footer budget"));
    }
    for batch in parquet_batches(root, &files, check)? {
        crate::duckdb_connection::reset_external_file_cache(connection)?;
        check_stage()?;
        let source = parquet_source(
            &root.join("segments"),
            batch,
            &sql_columns(OPERATION_COLUMNS),
        )?;
        connection
            .execute_batch(&format!(
                "INSERT INTO work_operation_lookup SELECT o.* FROM ({source}) o \
                 JOIN work_operation_addresses a USING (operation_id)"
            ))
            .map_err(query_error)?;
    }
    check()?;
    let (rows, unique, mismatch, expected): (u64, u64, bool, u64) = connection
        .query_row(
            "SELECT count(*), count(DISTINCT o.operation_id), \
         COALESCE(bool_or(o.first_sequence IS DISTINCT FROM a.first_sequence),false), \
         (SELECT count(*) FROM work_operation_addresses) \
         FROM work_operation_lookup o JOIN work_operation_addresses a USING (operation_id)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .map_err(query_error)?;
    if mismatch || rows != unique {
        return Err(invalid(
            "operation lookup disagrees with its current id index",
        ));
    }
    if rows != expected {
        return Err(invalid("operation lookup is missing indexed state"));
    }
    Ok(false)
}
