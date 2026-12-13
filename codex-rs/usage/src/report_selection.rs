//! Finite reports that span the raw record-ID retention boundary.
use duckdb::Connection;

use crate::Result;
use crate::TimeRange;
use crate::UsageReader;
use crate::reader_query::query_error;
use crate::review_aggregate::TOKEN_PREDICATE;

/// Keep one copy of each actual combination of operation dimensions in large
/// finite reports. The per-operation table still has every interval and exact
/// link. A detail page can read its full rows from the pinned input on demand.
pub(super) fn materialize_operations(connection: &Connection, source: &str) -> Result<()> {
    let dimensions = [
        "kind",
        "account_id",
        "thread_id",
        "repository_id",
        "model",
        "tool",
        "phase",
        "activity",
        "classification",
        "coverage",
        "outcome",
        "agent_id",
        "work_native_project_id",
        "workstream_id",
        "work_outcome_id",
    ];
    let keys = dimensions
        .iter()
        .map(|column| format!("o.{column} IS NOT DISTINCT FROM d.{column}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let dimensions = dimensions.join(",");
    connection
        .execute_batch(&format!(
            "CREATE TEMP TABLE operation_dimensions AS \
             SELECT row_number() OVER ()::UBIGINT dimension_id, * \
             FROM (SELECT DISTINCT {dimensions} FROM ({source})); \
             CREATE TEMP TABLE operation_facts AS \
             SELECT d.dimension_id, o.operation_id, o.source_sequence, o.response_id, \
                    o.started_at_ms, o.ended_at_ms, o.terminal_observed, o.attempt_number, \
                    o.retry_of_operation_id, o.rework_of_operation_id, o.work_binding_start_sequence \
             FROM ({source}) o JOIN operation_dimensions d ON {keys}; \
             CREATE TEMP VIEW selected_operations AS \
             SELECT * EXCLUDE (dimension_id) FROM operation_facts JOIN operation_dimensions USING (dimension_id)"
        ))
        .map_err(query_error)
}

/// Provider response IDs only serve equality links to operations. A late
/// explicit operation reference can bring another response into scope, so
/// preserve the IDs whenever that indexed lookup could be needed.
pub(super) fn contribution_projection(
    connection: &Connection,
    source: &str,
    tail_response: bool,
) -> Result<String> {
    let has_response = tail_response
        || connection
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM selected_operations WHERE response_id IS NOT NULL)",
                [],
                |row| row.get::<_, bool>(0),
            )
            .map_err(query_error)?
        || connection
            .query_row(
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM ({source}) WHERE operation_id IS NOT NULL \
                     AND work_native_project_id IS NULL AND ({TOKEN_PREDICATE}))"
                ),
                [],
                |row| row.get::<_, bool>(0),
            )
            .map_err(query_error)?;
    let response = if has_response {
        "response_id"
    } else {
        "NULL::VARCHAR AS response_id"
    };
    Ok(format!(
        "SELECT record_id,operation_id,{response},thread_id,event,coverage,phase,activity,classification, \
         input_tokens,cached_input_tokens,output_tokens,reasoning_output_tokens,provider_total_tokens, \
         cache_write_input_tokens,missing_observations,observation_count,provider_total_unknowns, \
         cache_write_unknowns,missing_observations_sum,work_native_project_id,workstream_id, \
         work_outcome_id,context_size,cost_provenance,actual_billing_micros FROM ({source})"
    ))
}

pub(super) struct Selection {
    pub(super) facts: String,
    pub(super) records: u64,
    pub(super) unique: bool,
}

/// Count the complete selection before filtering out non-measurement events.
/// The narrow pass avoids sorting every historical row with its full context
/// and cost metadata. A hash can prove uniqueness but never identity.
pub(super) fn select(connection: &Connection, source: String, weighted: bool) -> Result<Selection> {
    // A detail row represents one observation. For a retained group we use
    // its actual weight only if the hash bucket contains exactly one row.
    let weight = if weighted {
        "max(COALESCE(observation_count,1))"
    } else {
        "1::UBIGINT"
    };
    connection
        .execute_batch(&format!(
            "CREATE TEMP TABLE contribution_keys AS \
             SELECT CASE WHEN occurrences > 1 THEN digest END repeated_digest, \
                    sum(CASE WHEN occurrences > 1 THEN occurrences ELSE weight END)::UBIGINT records \
             FROM (SELECT hash(record_id) digest, count(*) occurrences, {weight} weight \
                   FROM ({source}) GROUP BY digest) \
             GROUP BY repeated_digest"
        ))
        .map_err(query_error)?;
    let (singles, repeated): (u64, u64) = connection
        .query_row(
            "SELECT COALESCE(sum(records) FILTER (WHERE repeated_digest IS NULL),0)::UBIGINT, \
                    COALESCE(sum(records) FILTER (WHERE repeated_digest IS NOT NULL),0)::UBIGINT \
             FROM contribution_keys",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(query_error)?;
    if repeated == 0 {
        return Ok(Selection {
            facts: source,
            records: singles,
            unique: true,
        });
    }

    // Keep distinct colliding IDs and the earliest selected version of each
    // reused ID, even when a later version has a different event type.
    let same_hash = "hash(f.record_id) = k.repeated_digest";
    connection
        .execute_batch(&format!(
            "CREATE TEMP TABLE repeated_contributions AS \
             SELECT f.* FROM ({source}) f SEMI JOIN contribution_keys k ON {same_hash} \
             QUALIFY row_number() OVER (PARTITION BY record_id ORDER BY source_sequence)=1"
        ))
        .map_err(query_error)?;
    let (distinct, records): (u64, u64) = connection
        .query_row(
            &format!(
                "SELECT count(*)::UBIGINT, \
                        ({singles} + sum(COALESCE(observation_count,1)))::UBIGINT \
                 FROM repeated_contributions"
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(query_error)?;
    Ok(Selection {
        facts: format!(
            "SELECT f.* FROM ({source}) f ANTI JOIN contribution_keys k ON {same_hash} \
             UNION ALL SELECT * FROM repeated_contributions"
        ),
        records,
        unique: distinct == repeated,
    })
}

/// A partially included raw aggregate cannot be reconstructed by summing
/// individual review observations. Keep the existing raw fallback in that case.
pub(super) fn covers_rollups(
    connection: &Connection,
    reader: &UsageReader,
    range: TimeRange,
    predicate: &str,
    weighted: bool,
) -> Result<bool> {
    if reader.manifest.token_rollup_files.is_empty() {
        return Ok(false);
    }
    let rollups =
        crate::review_storage::parquet_source(&reader.root, &reader.manifest.token_rollup_files)?;
    let start = range.start_ms();
    let end = range.end_ms();
    // Review rollups can combine multiple raw files, even across hours for
    // inactive threads. In that case prove the whole retired span is either
    // included or excluded before reusing weighted totals for the summary.
    let query = if weighted {
        format!(
            "SELECT COALESCE((min(first_at_ms) >= {start} AND max(last_at_ms) < {end}) \
                OR max(last_at_ms) < {start} OR min(first_at_ms) >= {end}, true) \
             FROM {rollups} r WHERE {predicate}"
        )
    } else {
        format!(
            "SELECT NOT EXISTS (SELECT 1 FROM {rollups} r WHERE {predicate} \
             AND first_at_ms < {end} AND last_at_ms >= {start} \
             AND (first_at_ms < {start} OR last_at_ms >= {end}))"
        )
    };
    connection
        .query_row(&query, [], |row| row.get(0))
        .map_err(query_error)
}
