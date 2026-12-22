//! Retained statistics without observation or operation identities.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;

use duckdb::Connection;

use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageManifest;
use crate::reader_query::empty_source;
use crate::reader_query::parquet_source as typed_source;
use crate::reader_query::retirement_deltas;
use crate::report_query::dimension_predicate;
use crate::report_query::foreground_tail;
use crate::report_query::sql_columns;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_state::ReviewOperation;
use crate::review_storage::CLASSIFICATION_COLUMNS;
use crate::review_storage::OPERATION_COLUMNS;
use crate::review_storage::parquet_batches;
use crate::review_storage::parquet_source;
use crate::review_storage::query_error;
use crate::review_storage::write_query;

const DIMENSIONS: &str = "account_id, thread_id, repository_id, worktree_key, model, tool, kind, outcome, phase, activity, classification, coverage, work_native_project_id, workstream_id, work_outcome_id";
const METRICS: &[&str] = &[
    "operation_count",
    "interval_sum_ms",
    "unknown_intervals",
    "unfinished",
    "rework_operations",
    "retry_operations",
    "observed_attempts",
    "linked_operations",
];
pub(crate) const COLUMNS: &[(&str, &str)] = &[
    ("bucket_at_ms", "BIGINT"),
    ("account_id", "VARCHAR"),
    ("thread_id", "VARCHAR"),
    ("repository_id", "VARCHAR"),
    ("worktree_key", "VARCHAR"),
    ("model", "VARCHAR"),
    ("tool", "VARCHAR"),
    ("kind", "VARCHAR"),
    ("outcome", "VARCHAR"),
    ("phase", "VARCHAR"),
    ("activity", "VARCHAR"),
    ("classification", "VARCHAR"),
    ("coverage", "VARCHAR"),
    ("work_native_project_id", "VARCHAR"),
    ("workstream_id", "VARCHAR"),
    ("work_outcome_id", "VARCHAR"),
    ("operation_count", "UBIGINT"),
    ("interval_sum_ms", "UBIGINT"),
    ("unknown_intervals", "UBIGINT"),
    ("unfinished", "UBIGINT"),
    ("rework_operations", "UBIGINT"),
    ("retry_operations", "UBIGINT"),
    ("observed_attempts", "UBIGINT"),
    ("linked_operations", "UBIGINT"),
];

pub(crate) const TOKEN_PREDICATE: &str = "event = 'token_observation' OR provider_total_tokens IS NOT NULL OR input_tokens <> 0 OR output_tokens <> 0 OR cached_input_tokens <> 0 OR reasoning_output_tokens <> 0 OR cache_write_input_tokens <> 0";

/// Only current addresses count, even when an ID has been reused after
/// retirement. Each request comes from one publication sidecar.
pub(crate) fn operation_addresses(
    root: &Path,
    connection: &Connection,
    descriptor: &ReviewProjectionDescriptor,
    source: &str,
) -> Result<BTreeMap<String, u64>> {
    if descriptor.partitions.is_empty() {
        return Ok(BTreeMap::new());
    }
    let ids = connection
        .prepare(&format!(
            "SELECT DISTINCT operation_id FROM {source} WHERE operation_id IS NOT NULL"
        ))
        .map_err(query_error)?
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(query_error)?
        .collect::<duckdb::Result<Vec<_>>>()
        .map_err(query_error)?;
    if ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let partitions = descriptor
        .partitions
        .iter()
        .map(|partition| (partition.partition, partition.clone()))
        .collect();
    let index = crate::operation_id_index::load(root, descriptor)?;
    crate::review_projection::find_addresses(
        root,
        &partitions,
        ids,
        index.as_ref(),
        connection,
        crate::read_cancel::check,
    )
}

/// The retained set after every statement is bounded by the current
/// partition's IDs or the current fragment's links, even for repeated keys.
fn retain_matches(
    root: &Path,
    connection: &Connection,
    table: &str,
    files: &[String],
    columns: &[(&str, &str)],
    predicate: &str,
    winners: &str,
) -> Result<()> {
    let empty = empty_source(columns);
    connection
        .execute_batch(&format!("CREATE OR REPLACE TEMP TABLE {table} AS {empty}"))
        .map_err(query_error)?;
    if files.is_empty() {
        return Ok(());
    }
    for batch in parquet_batches(root, files, crate::read_cancel::check)? {
        crate::duckdb_connection::reset_external_file_cache(connection)?;
        let rows = typed_source(&root.join("segments"), batch, columns)?;
        connection
            .execute_batch(&format!(
                "CREATE TEMP TABLE next_matches AS SELECT * FROM (\
                SELECT * FROM {table} UNION ALL SELECT * FROM ({rows}) WHERE {predicate}\
             ) QUALIFY {winners}; \
             DROP TABLE {table}; ALTER TABLE next_matches RENAME TO {table}"
            ))
            .map_err(query_error)?;
    }
    Ok(())
}

fn classifications(
    root: &Path,
    connection: &Connection,
    descriptor: &ReviewProjectionDescriptor,
    targets: &str,
) -> Result<()> {
    retain_matches(
        root,
        connection,
        "retirement_classes",
        &descriptor.classification_files,
        &sql_columns(CLASSIFICATION_COLUMNS),
        &format!("operation_id IN ({targets})"),
        "row_number() OVER (PARTITION BY operation_id ORDER BY source_sequence DESC) = 1",
    )
}

/// Keep the operation's taxonomy available until its token links have been
/// replaced by self-contained aggregates. The candidate set is one partition.
pub(crate) fn referenced_operations(
    root: &Path,
    connection: &Connection,
    descriptor: &ReviewProjectionDescriptor,
    operations: &[ReviewOperation],
) -> Result<BTreeSet<String>> {
    if descriptor.contribution_fragments.is_empty() || operations.is_empty() {
        return Ok(BTreeSet::new());
    }
    let files: Vec<_> =
        match crate::review_compaction::selection(root, descriptor, TimeRange::all()) {
            Some(compacted)
                if descriptor
                    .contribution_fragments
                    .iter()
                    .all(|fragment| fragment.min_observed_at_ms < i64::MAX) =>
            {
                compacted.into_iter().map(|(file, _)| file).collect()
            }
            _ => descriptor
                .contribution_fragments
                .iter()
                .map(|fragment| fragment.file.clone())
                .collect(),
        };
    let candidates = foreground_tail(
        connection,
        "candidate_operations",
        &[("operation_id", "VARCHAR"), ("response_id", "VARCHAR")],
        operations,
    )?;
    let mut referenced = BTreeSet::new();
    for batch in parquet_batches(root, &files, crate::read_cancel::check)? {
        crate::duckdb_connection::reset_external_file_cache(connection)?;
        let source = parquet_source(root, batch)?;
        let mut statement = connection.prepare(&format!(
            "WITH links AS (SELECT operation_id, response_id FROM {source} WHERE {TOKEN_PREDICATE}) \
             SELECT operation_id FROM ({candidates}) WHERE operation_id IN (SELECT operation_id FROM links) \
             OR response_id IN (SELECT response_id FROM links)"
        )).map_err(query_error)?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(query_error)?;
        for id in rows {
            referenced.insert(id.map_err(query_error)?);
        }
        if referenced.len() == operations.len() {
            break;
        }
    }
    Ok(referenced)
}

pub(crate) fn retain_operations(
    root: &Path,
    connection: &Connection,
    descriptor: &mut ReviewProjectionDescriptor,
    operations: &[ReviewOperation],
    inactive: &str,
    stamp: &str,
) -> Result<()> {
    if operations.is_empty() {
        return Ok(());
    }
    let source = foreground_tail(
        connection,
        "retiring_operations",
        &sql_columns(OPERATION_COLUMNS),
        operations,
    )?;
    classifications(
        root,
        connection,
        descriptor,
        "SELECT operation_id FROM retiring_operations",
    )?;
    let source = format!(
        "SELECT o.* EXCLUDE (phase, activity, classification), \
         COALESCE(c.phase,o.phase) phase, COALESCE(c.activity,o.activity) activity, \
         COALESCE(c.classification,o.classification) classification \
         FROM ({source}) o LEFT JOIN retirement_classes c USING (operation_id)"
    );
    let at = "COALESCE(ended_at_ms, started_at_ms, observed_at_ms)::HUGEINT";
    let bucket = format!(
        "CASE WHEN {inactive} THEN NULL ELSE {at} - (({at} % 3600000 + 3600000) % 3600000) END"
    );
    let file = format!("review-operation-rollup-{stamp}.parquet");
    let statistics = detail_statistics(&source, TimeRange::all());
    write_query(
        connection,
        root,
        &file,
        &aggregate_query(&statistics, &bucket),
    )?;
    descriptor.operation_rollup_files.push(file);
    Ok(())
}

fn aggregate_query(source: &str, bucket: &str) -> String {
    let metrics = METRICS
        .iter()
        .map(|name| format!("sum({name})::UBIGINT {name}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT ({bucket})::BIGINT bucket_at_ms, {DIMENSIONS}, {metrics} \
         FROM ({source}) GROUP BY ALL"
    )
}

pub(crate) fn merge_operation_rollups(
    root: &Path,
    connection: &Connection,
    descriptor: &mut ReviewProjectionDescriptor,
    inactive: &str,
    stamp: &str,
) -> Result<bool> {
    let inputs = descriptor
        .operation_rollup_files
        .iter()
        .take(8)
        .cloned()
        .collect::<Vec<_>>();
    if inputs.is_empty() {
        return Ok(false);
    }
    let source = format!(
        "({})",
        typed_source(&root.join("segments"), &inputs, COLUMNS)?
    );
    let needs_conversion = inputs.len() > 1
        || connection
            .query_row(
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM {source} WHERE {inactive} AND bucket_at_ms IS NOT NULL)"
                ),
                [],
                |row| row.get::<_, bool>(0),
            )
            .map_err(crate::review_storage::query_error)?;
    if !needs_conversion {
        return Ok(false);
    }
    let file = format!("review-operation-merged-{stamp}.parquet");
    write_query(
        connection,
        root,
        &file,
        &aggregate_query(
            &format!("SELECT * FROM {source}"),
            &format!("CASE WHEN {inactive} THEN NULL ELSE bucket_at_ms END"),
        ),
    )?;
    descriptor.operation_rollup_files.drain(..inputs.len());
    descriptor.operation_rollup_files.push(file);
    Ok(true)
}

/// Detail is clipped exactly. Retained rows carry full measured intervals;
/// finite reports explicitly disclose the discarded interval boundaries.
pub(crate) fn detail_statistics(source: &str, range: TimeRange) -> String {
    let start = range.start_ms();
    let end = range.end_ms();
    format!(
        "SELECT *, 1::UBIGINT operation_count, \
         CASE WHEN started_at_ms IS NOT NULL AND ended_at_ms IS NOT NULL THEN \
         GREATEST(0, LEAST(ended_at_ms::HUGEINT,{end}) - GREATEST(started_at_ms::HUGEINT,{start})) \
         ELSE 0 END::UBIGINT interval_sum_ms, \
         (started_at_ms IS NULL OR ended_at_ms IS NULL)::UBIGINT unknown_intervals, \
         (NOT terminal_observed)::UBIGINT unfinished, \
         (kind <> 'wait' AND rework_of_operation_id IS NOT NULL)::UBIGINT rework_operations, \
         (kind = 'model_request' AND retry_of_operation_id IS NOT NULL)::UBIGINT retry_operations, \
         (kind = 'model_request' AND attempt_number IS NOT NULL)::UBIGINT observed_attempts, \
         (kind <> 'wait' AND (retry_of_operation_id IS NOT NULL OR rework_of_operation_id IS NOT NULL))::UBIGINT linked_operations FROM ({source})"
    )
}

pub(crate) fn statistics_source(
    operations: &str,
    retained: &str,
    range: TimeRange,
    batched_operations: bool,
    fold: Statistics,
) -> String {
    let metrics = METRICS.join(", ");
    let detail = detail_statistics(operations, range);
    if !batched_operations {
        return format!("SELECT {DIMENSIONS}, {metrics} FROM ({detail}) UNION ALL {retained}");
    }
    // Both sides have already applied the exact scope. Keep only the
    // dimensions used by report counts, facets and work attribution.
    let dimensions = "thread_id,repository_id,worktree_key,tool,kind,outcome,phase,activity,classification, \
         work_native_project_id,workstream_id,work_outcome_id";
    let columns = format!("{dimensions},{metrics}");
    let rows =
        format!("SELECT {columns} FROM ({detail}) UNION ALL SELECT {columns} FROM ({retained})");
    match fold {
        Statistics::Detail => rows,
        Statistics::Grouped => {
            // Each consumer uses additive counts, never a row count. Coalesce
            // older missing link counters per row, before combining them.
            let sums = METRICS
                .iter()
                .map(|name| {
                    let value = if *name == "linked_operations" {
                        "COALESCE(linked_operations,rework_operations)"
                    } else {
                        name
                    };
                    format!("sum({value})::UBIGINT {name}")
                })
                .collect::<Vec<_>>()
                .join(",");
            format!("SELECT {dimensions},{sums} FROM ({rows}) GROUP BY ALL")
        }
    }
}

pub(crate) enum Statistics {
    Detail,
    Grouped,
}

/// Retained-only metrics let exceptional live-operation overrides compose with
/// immutable totals without counting either source twice.
pub(crate) fn retained_statistics_source(
    retained: &str,
    range: TimeRange,
    filter: &UsageFilter,
) -> String {
    let time = if range == TimeRange::all() {
        "true".into()
    } else {
        format!(
            "bucket_at_ms >= {} AND bucket_at_ms < {}",
            range.start_ms(),
            range.end_ms()
        )
    };
    let metrics = METRICS.join(", ");
    format!(
        "SELECT {DIMENSIONS}, {metrics} FROM ({retained}) r \
         WHERE {} AND {time}",
        dimension_predicate(filter)
    )
}

/// Assign token effort only through captured canonical links. Retained rows
/// already contain their assignment; missing or conflicting links stay null.
pub(crate) fn work_contribution_source(contributions: &str, operations: &str) -> String {
    format!(
        "WITH facts AS ({contributions}), ops AS ({operations}), \
         links AS (SELECT response_id,min(operation_id) operation_id FROM ops \
             WHERE response_id IS NOT NULL GROUP BY response_id HAVING count(*)=1), \
         attributed AS (SELECT f.*, CASE WHEN d.operation_id IS NOT NULL \
             AND l.operation_id IS NOT NULL AND d.operation_id <> l.operation_id THEN NULL \
             ELSE COALESCE(d.operation_id,l.operation_id) END linked_operation \
             FROM facts f LEFT JOIN ops d ON f.operation_id=d.operation_id \
             LEFT JOIN links l ON f.response_id=l.response_id) \
         SELECT f.* EXCLUDE (linked_operation,work_native_project_id,workstream_id,work_outcome_id), \
             COALESCE(f.work_native_project_id,o.work_native_project_id) work_native_project_id, \
             CASE WHEN f.work_native_project_id IS NOT NULL THEN f.workstream_id ELSE o.workstream_id END workstream_id, \
             CASE WHEN f.work_native_project_id IS NOT NULL THEN f.work_outcome_id ELSE o.work_outcome_id END work_outcome_id, \
             f.linked_operation work_operation_id \
         FROM attributed f LEFT JOIN ops o ON f.linked_operation=o.operation_id"
    )
}

/// Apply signed corrections and inherited taxonomy while record/response links
/// still exist. The resulting rollup no longer depends on correction sidecars.
pub(crate) fn retained_contribution_source(
    root: &Path,
    connection: &Connection,
    manifest: &UsageManifest,
    descriptor: &ReviewProjectionDescriptor,
    source: &str,
) -> Result<String> {
    connection.execute_batch(&format!(
        "CREATE TEMP TABLE retiring_keys AS SELECT record_id, operation_id, response_id FROM {source}"
    )).map_err(query_error)?;
    retirement_deltas(
        root,
        connection,
        manifest,
        "SELECT record_id FROM retiring_keys",
    )?;
    // Response-only links have no operation-ID index. Check every partition
    // for those, retaining all direct links but just two witnesses per
    // response to distinguish a unique response from an ambiguous one.
    let responses: bool = connection
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM retiring_keys WHERE response_id IS NOT NULL)",
            [],
            |row| row.get(0),
        )
        .map_err(query_error)?;
    let files = if responses {
        descriptor
            .partitions
            .iter()
            .map(|partition| partition.file.clone())
            .collect::<Vec<_>>()
    } else {
        let addresses = operation_addresses(root, connection, descriptor, "retiring_keys")?;
        let partitions = addresses
            .values()
            .map(|sequence| (sequence - 1) / REVIEW_PARTITION_SIZE)
            .collect::<BTreeSet<_>>();
        descriptor
            .partitions
            .iter()
            .filter(|partition| partitions.contains(&partition.partition))
            .map(|partition| partition.file.clone())
            .collect()
    };
    let direct = "operation_id IN (SELECT operation_id FROM retiring_keys)";
    retain_matches(
        root,
        connection,
        "retirement_links",
        &files,
        &[
            ("operation_id", "VARCHAR"),
            ("response_id", "VARCHAR"),
            ("phase", "VARCHAR"),
            ("activity", "VARCHAR"),
            ("classification", "VARCHAR"),
            ("work_native_project_id", "VARCHAR"),
            ("workstream_id", "VARCHAR"),
            ("work_outcome_id", "VARCHAR"),
        ],
        &format!("{direct} OR response_id IN (SELECT response_id FROM retiring_keys)"),
        &format!(
            "{direct} OR row_number() OVER (PARTITION BY response_id ORDER BY operation_id) <= 2"
        ),
    )?;
    classifications(
        root,
        connection,
        descriptor,
        "SELECT operation_id FROM retiring_keys UNION ALL SELECT operation_id FROM retirement_links",
    )?;
    let operations = "SELECT * FROM retirement_links";
    let work = work_contribution_source(&format!("SELECT * FROM {source}"), operations);
    Ok(format!(
        "WITH facts AS ({work}), \
         ops AS ({operations}), \
         links AS (SELECT response_id,min(operation_id) operation_id FROM ops \
             WHERE response_id IS NOT NULL GROUP BY response_id HAVING count(*)=1), \
         attributed AS (SELECT f.*,COALESCE(o.operation_id,l.operation_id,f.operation_id) linked_operation \
             FROM facts f LEFT JOIN ops o ON f.operation_id=o.operation_id \
             LEFT JOIN links l ON f.response_id=l.response_id) \
         SELECT f.* EXCLUDE (linked_operation,input_tokens,cached_input_tokens,output_tokens,reasoning_output_tokens,phase,activity,classification) \
             REPLACE ({corrected_price} AS cost_provenance), \
         f.input_tokens::HUGEINT+COALESCE(d.i,0) input_tokens, \
         f.cached_input_tokens::HUGEINT+COALESCE(d.c,0) cached_input_tokens, \
         f.output_tokens::HUGEINT+COALESCE(d.o,0) output_tokens, \
         f.reasoning_output_tokens::HUGEINT+COALESCE(d.r,0) reasoning_output_tokens, \
         COALESCE(c.phase,o.phase,f.phase) phase, COALESCE(c.activity,o.activity,f.activity) activity, \
         COALESCE(c.classification,o.classification,f.classification) classification \
         FROM attributed f LEFT JOIN retirement_deltas d USING(record_id) \
         LEFT JOIN ops o ON f.linked_operation=o.operation_id \
         LEFT JOIN retirement_classes c ON f.linked_operation=c.operation_id",
        corrected_price = crate::cost_rollup::corrected_provenance("f"),
    ))
}
