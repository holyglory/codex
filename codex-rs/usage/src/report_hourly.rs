//! A scoped finite report may use hourly raw segments instead of wide review fragments.
use duckdb::Connection;

use super::sql_columns;
use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::reader_query::RECORD_COLUMNS;
use crate::reader_query::empty_source;
use crate::reader_query::matching_files;
use crate::reader_query::milliseconds_expression;
use crate::reader_query::parquet_source;
use crate::reader_query::query_error;
use crate::review_storage::CONTRIBUTION_COLUMNS;
use crate::review_storage::parquet_batches;

/// Read finite dimension contributions from the hourly membership index. The
/// immutable review contribution fragments are intentionally append-only and
/// broad, so scanning them for one repository would decode the full history.
/// Hourly segments retain the same facts with a much narrower file set.
pub(super) fn contribution_source(
    connection: &Connection,
    reader: &UsageReader,
    range: TimeRange,
    filter: &UsageFilter,
) -> Result<Option<String>> {
    if range == TimeRange::all()
        || filter.model.is_some()
        || filter.account_id.is_none()
            && filter.repository_id.is_none()
            && filter.thread_id.is_none()
            && filter.thread_ids.is_none()
        || reader.manifest.membership_files.is_empty() && reader.manifest.membership_file.is_none()
    {
        return Ok(None);
    }
    let files = matching_files(connection, reader, range, filter)?;
    if files.is_empty() {
        return Ok(Some(empty_source(&sql_columns(CONTRIBUTION_COLUMNS))));
    }
    let predicate = super::dimension_predicate(filter);
    let groups = parquet_batches(&reader.root, &files, crate::read_cancel::check)?;
    let source = if groups.len() > 1 {
        // Preserve the hourly route when the raw index is the only complete
        // source. Scope each batch before the cross-file record ranking.
        connection
            .execute_batch("SET enable_external_file_cache = false")
            .map_err(query_error)?;
        for (index, batch) in groups.into_iter().enumerate() {
            crate::read_cancel::check()?;
            let raw = parquet_source(&reader.root.join("segments"), batch, RECORD_COLUMNS)?;
            let write = if index == 0 {
                "CREATE TEMP TABLE hourly_raw AS"
            } else {
                "INSERT INTO hourly_raw BY NAME"
            };
            let time = milliseconds_expression("observed_at");
            connection.execute_batch(&format!("{write} SELECT * FROM ({raw}) r WHERE {predicate} AND {time} >= {} AND {time} < {}", range.start_ms(),range.end_ms())).map_err(query_error)?;
        }
        "SELECT * FROM hourly_raw".to_string()
    } else {
        parquet_source(&reader.root.join("segments"), &files, RECORD_COLUMNS)?
    };
    let observed_at_ms = milliseconds_expression("observed_at");
    let fields = [
        "id AS record_id".into(),
        format!("row_number() OVER (ORDER BY {observed_at_ms}, id)::UBIGINT AS source_sequence"),
        format!("{observed_at_ms} AS observed_at_ms"),
        "operation_id".into(),
        "response_id".into(),
        "account_id".into(),
        "thread_id".into(),
        "repository_id".into(),
        "model".into(),
        "tool".into(),
        "event".into(),
        "coverage".into(),
        "phase".into(),
        "activity".into(),
        "classification".into(),
        "input_tokens".into(),
        "cached_input_tokens".into(),
        "output_tokens".into(),
        "reasoning_output_tokens".into(),
        "provider_total_tokens".into(),
        "cache_write_input_tokens".into(),
        "missing_observations".into(),
        "NULL::UBIGINT observation_count".into(),
        "NULL::UBIGINT provider_total_unknowns".into(),
        "NULL::UBIGINT cache_write_unknowns".into(),
        "NULL::UBIGINT missing_observations_sum".into(),
        "attempt_number".into(),
        "rework_of_operation_id".into(),
        "NULL::VARCHAR work_native_project_id".into(),
        "NULL::VARCHAR workstream_id".into(),
        "NULL::VARCHAR work_outcome_id".into(),
        "context_size".into(),
        "cost_provenance".into(),
        "actual_billing_micros".into(),
    ]
    .join(", ");
    Ok(Some(format!(
        "SELECT * FROM (SELECT {fields} FROM ({source}) AS r WHERE {predicate}) AS facts \
         QUALIFY row_number() OVER (PARTITION BY record_id ORDER BY source_sequence) = 1"
    )))
}
