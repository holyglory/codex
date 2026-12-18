use std::path::Path;

use duckdb::Connection;
use serde::Serialize;

use crate::RecordCursor;
use crate::RecordKind;
use crate::RepositoryUsage;
use crate::Result;
use crate::StorageError;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::UsageRecord;
use crate::UsageTotals;
use crate::duckdb_connection::ReadBudget;
use crate::review_storage::parquet_batches;

pub(crate) const RECORD_COLUMNS: &[(&str, &str)] = &[
    ("id", "VARCHAR"),
    ("observed_at", "BIGINT"),
    ("operation_id", "VARCHAR"),
    ("thread_id", "VARCHAR"),
    ("repository_id", "VARCHAR"),
    ("account_id", "VARCHAR"),
    ("model", "VARCHAR"),
    ("tool", "VARCHAR"),
    ("activity", "VARCHAR"),
    ("phase", "VARCHAR"),
    ("classification", "VARCHAR"),
    ("event", "VARCHAR"),
    ("coverage", "VARCHAR"),
    ("started_at", "BIGINT"),
    ("ended_at", "BIGINT"),
    ("input_tokens", "UBIGINT"),
    ("cached_input_tokens", "UBIGINT"),
    ("output_tokens", "UBIGINT"),
    ("reasoning_output_tokens", "UBIGINT"),
    ("parent_thread_id", "VARCHAR"),
    ("turn_id", "VARCHAR"),
    ("response_id", "VARCHAR"),
    ("outcome", "VARCHAR"),
    ("duration_ms", "UBIGINT"),
    ("attempt_number", "UBIGINT"),
    ("provider_total_tokens", "UBIGINT"),
    ("cache_write_input_tokens", "UBIGINT"),
    ("missing_observations", "UBIGINT"),
    ("rework_of_operation_id", "VARCHAR"),
    ("observed_at_ms", "BIGINT"),
    ("started_at_ms", "BIGINT"),
    ("ended_at_ms", "BIGINT"),
    ("process_id", "VARCHAR"),
    ("agent_id", "VARCHAR"),
    ("approval_decision", "VARCHAR"),
    ("approval_source", "VARCHAR"),
    ("taxonomy_version", "UBIGINT"),
    ("heartbeat_count", "UBIGINT"),
    ("retry_of_operation_id", "VARCHAR"),
    ("context_size", "VARCHAR"),
    ("cost_provenance", "VARCHAR"),
    ("actual_billing_micros", "UBIGINT"),
];
pub(crate) const CORRECTION_COLUMNS: &[(&str, &str)] = &[
    ("id", "VARCHAR"),
    ("record_id", "VARCHAR"),
    ("observed_at", "BIGINT"),
    ("input_tokens_delta", "BIGINT"),
    ("cached_input_tokens_delta", "BIGINT"),
    ("output_tokens_delta", "BIGINT"),
    ("reasoning_output_tokens_delta", "BIGINT"),
];

pub(crate) struct SnapshotQuery {
    _registration: crate::read_cancel::Registration,
    pub(crate) connection: Connection,
    pub(crate) source: String,
    pub(crate) corrections: String,
    rollups: String,
}

impl SnapshotQuery {
    pub(crate) fn new(
        reader: &UsageReader,
        range: TimeRange,
        filter: &UsageFilter,
    ) -> Result<Self> {
        let connection = crate::duckdb_connection::open_read_in_memory(ReadBudget::Report)
            .map_err(query_error)?;
        let files = matching_files(&connection, reader, range, filter)?;
        Self::from_files(connection, reader, range, filter, &files)
    }

    fn from_files(
        connection: Connection,
        reader: &UsageReader,
        range: TimeRange,
        filter: &UsageFilter,
        files: &[impl AsRef<str>],
    ) -> Result<Self> {
        let registration = crate::read_cancel::register(&connection)?;
        let directory = reader.root.join("segments");
        let immutable = parquet_source(&directory, files, RECORD_COLUMNS)?;
        let tail = values_source(
            &crate::report_query::canonical_tail(reader, &connection)?,
            RECORD_COLUMNS,
        )?;
        let mut predicates = vec![format!(
            "effective_observed_at_ms >= {} AND effective_observed_at_ms < {}",
            range.start_ms(),
            range.end_ms()
        )];
        for (column, value) in [
            ("account_id", &filter.account_id),
            ("thread_id", &filter.thread_id),
            ("repository_id", &filter.repository_id),
            ("model", &filter.model),
        ] {
            if let Some(value) = value {
                predicates.push(format!("{column} = {}", quoted(value)));
            }
        }
        if let Some(threads) = &filter.thread_ids {
            predicates.push(if threads.is_empty() {
                "false".to_string()
            } else {
                format!(
                    "thread_id IN ({})",
                    threads
                        .iter()
                        .map(|id| quoted(id))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            });
        }
        let milliseconds = ["observed_at", "started_at", "ended_at"]
            .iter()
            .map(|column| {
                format!(
                    "{} AS effective_{column}_ms",
                    milliseconds_expression(column)
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let source = format!(
            "SELECT * EXCLUDE (source_priority) FROM \
             (SELECT *, {milliseconds} FROM \
              (SELECT *, 0 AS source_priority FROM ({immutable}) UNION ALL \
               SELECT *, 1 AS source_priority FROM ({tail}))) \
             WHERE {} QUALIFY row_number() OVER (PARTITION BY id ORDER BY source_priority) = 1",
            predicates.join(" AND ")
        );
        let correction_segments = parquet_source(
            &directory,
            &reader.manifest.correction_files,
            CORRECTION_COLUMNS,
        )?;
        let correction_tail = values_source(&reader.corrections, CORRECTION_COLUMNS)?;
        let eligible = eligible_corrections(&reader.manifest);
        let corrections = format!(
            "SELECT * FROM ({correction_segments} UNION ALL {correction_tail}) \
             WHERE {eligible} \
             QUALIFY row_number() OVER (PARTITION BY id ORDER BY observed_at) = 1"
        );
        Ok(Self {
            _registration: registration,
            connection,
            source,
            corrections,
            rollups: crate::token_rollup::source(reader, range, filter)?,
        })
    }

    pub(crate) fn totals(&self) -> Result<UsageTotals> {
        let raw = format!(
            "WITH records AS ({}), corrections AS ({}) \
             SELECT CAST(COALESCE(SUM(r.input_tokens::HUGEINT + COALESCE(c.i, 0)), 0) AS BIGINT), \
                    CAST(COALESCE(SUM(r.cached_input_tokens::HUGEINT + COALESCE(c.c, 0)), 0) AS BIGINT), \
                    CAST(COALESCE(SUM(r.output_tokens::HUGEINT + COALESCE(c.o, 0)), 0) AS BIGINT), \
                    CAST(COALESCE(SUM(r.reasoning_output_tokens::HUGEINT + COALESCE(c.r, 0)), 0) AS BIGINT), \
                    COUNT(*) FROM records r LEFT JOIN \
             (SELECT record_id, SUM(input_tokens_delta) i, SUM(cached_input_tokens_delta) c, \
                     SUM(output_tokens_delta) o, SUM(reasoning_output_tokens_delta) r \
              FROM corrections GROUP BY record_id) c ON r.id = c.record_id",
            self.source, self.corrections
        );
        let query = format!(
            "WITH combined(input_tokens,cached_input_tokens,output_tokens,reasoning_output_tokens,records) AS \
             ({raw} UNION ALL SELECT input_tokens,cached_input_tokens,output_tokens,reasoning_output_tokens,records FROM ({})) \
             SELECT COALESCE(sum(input_tokens),0)::BIGINT, COALESCE(sum(cached_input_tokens),0)::BIGINT, \
             COALESCE(sum(output_tokens),0)::BIGINT, COALESCE(sum(reasoning_output_tokens),0)::BIGINT, \
             COALESCE(sum(records),0)::UBIGINT FROM combined",
            self.rollups
        );
        self.connection
            .query_row(&query, [], |row| {
                Ok(UsageTotals {
                    input_tokens: row.get(0)?,
                    cached_input_tokens: row.get(1)?,
                    output_tokens: row.get(2)?,
                    reasoning_output_tokens: row.get(3)?,
                    records: row.get(4)?,
                })
            })
            .map_err(query_error)
    }

    pub(crate) fn records(
        &self,
        kind: RecordKind,
        after: Option<&RecordCursor>,
        limit: usize,
    ) -> Result<Vec<UsageRecord>> {
        let mut predicates = vec![match kind {
            RecordKind::All => "true".to_string(),
            RecordKind::Tool => "tool IS NOT NULL".to_string(),
            RecordKind::Activity => "activity IS NOT NULL".to_string(),
            RecordKind::Tokens => crate::review_aggregate::TOKEN_PREDICATE.to_owned(),
            RecordKind::Threads => "event IN ('thread_started','thread_stopped')".to_string(),
            RecordKind::Turns => "event IN ('turn_started','turn_finished')".to_string(),
            RecordKind::Classifications => "event = 'classification_correction' OR (starts_with(event,'activity_') AND NOT starts_with(event,'activity_span_'))".to_string(),
            RecordKind::ActivitySpans => "starts_with(event,'activity_span_')".to_string(),
            RecordKind::Coverage => "event = 'coverage_gap' OR missing_observations IS NOT NULL".to_string(),
            RecordKind::Lifecycle => "starts_with(event,'process_') OR starts_with(event,'thread_') OR starts_with(event,'turn_') OR starts_with(event,'agent_') OR starts_with(event,'activity_') OR starts_with(event,'retry_wait_')".to_string(),
            RecordKind::Repositories => "starts_with(event,'repository_')".to_string(),
            RecordKind::RepositoryIdentities => "event = 'repository_identity_observed'".to_string(),
            RecordKind::RepositoryAttributions => "event = 'repository_attributed'".to_string(),
            RecordKind::RepositoryEvents => "event = 'repository_seen'".to_string(),
            RecordKind::Approvals => "event = 'tool_approval' OR starts_with(event,'tool_approval_')".to_string(),
            RecordKind::Processes => "starts_with(event,'process_')".to_string(),
            RecordKind::Agents => "starts_with(event,'agent_')".to_string(),
            RecordKind::Taxonomies => "event = 'taxonomy_registered'".to_string(),
        }];
        // Select the latest entity/span state before applying the page cursor.
        // Applying the cursor first would resurrect older snapshots on later pages.
        let entity_key = match kind {
            RecordKind::Processes => Some("process_id"),
            RecordKind::Agents => Some("COALESCE(operation_id, agent_id)"),
            RecordKind::ActivitySpans => Some("operation_id"),
            RecordKind::RepositoryIdentities => Some("repository_id"),
            RecordKind::Taxonomies => Some("taxonomy_version"),
            RecordKind::All
            | RecordKind::Tool
            | RecordKind::Activity
            | RecordKind::Tokens
            | RecordKind::Threads
            | RecordKind::Turns
            | RecordKind::Classifications
            | RecordKind::Coverage
            | RecordKind::Lifecycle
            | RecordKind::Repositories
            | RecordKind::RepositoryAttributions
            | RecordKind::RepositoryEvents
            | RecordKind::Approvals => None,
        };
        let source = entity_key.map_or_else(|| self.source.clone(), |key| format!(
            "SELECT * FROM ({}) WHERE ({}) QUALIFY row_number() OVER \
             (PARTITION BY {key} ORDER BY effective_observed_at_ms DESC, effective_ended_at_ms DESC NULLS LAST, heartbeat_count DESC NULLS LAST, id DESC) = 1",
            self.source, predicates[0]
        ));
        if let Some(after) = after {
            predicates.push(format!(
                "(effective_observed_at_ms, id) > ({}, {})",
                after.observed_at_ms,
                quoted(&after.id)
            ));
        }
        let query = format!(
            "SELECT * FROM ({}) WHERE {} ORDER BY effective_observed_at_ms, id LIMIT {limit}",
            source,
            predicates
                .iter()
                .map(|predicate| format!("({predicate})"))
                .collect::<Vec<_>>()
                .join(" AND ")
        );
        let mut statement = self.connection.prepare(&query).map_err(query_error)?;
        let mut rows = statement.query([]).map_err(query_error)?;
        let mut records = Vec::new();
        while let Some(row) = rows.next().map_err(query_error)? {
            records.push(crate::duckdb_snapshot::read_record(row)?);
        }
        Ok(records)
    }

    pub(crate) fn repositories(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RepositoryUsage>> {
        let after = after.map_or_else(
            || "true".to_string(),
            |id| format!("repository_id > {}", quoted(id)),
        );
        let raw = format!(
            "WITH records AS ({}), corrections AS ({}) \
             SELECT repository_id, MIN(r.effective_observed_at_ms), MAX(r.effective_observed_at_ms), \
                    CAST(COALESCE(SUM(r.input_tokens::HUGEINT + COALESCE(c.i, 0)), 0) AS BIGINT), \
                    CAST(COALESCE(SUM(r.cached_input_tokens::HUGEINT + COALESCE(c.c, 0)), 0) AS BIGINT), \
                    CAST(COALESCE(SUM(r.output_tokens::HUGEINT + COALESCE(c.o, 0)), 0) AS BIGINT), \
                    CAST(COALESCE(SUM(r.reasoning_output_tokens::HUGEINT + COALESCE(c.r, 0)), 0) AS BIGINT), \
                    COUNT(*) FROM records r LEFT JOIN \
             (SELECT record_id, SUM(input_tokens_delta) i, SUM(cached_input_tokens_delta) c, \
                     SUM(output_tokens_delta) o, SUM(reasoning_output_tokens_delta) r \
              FROM corrections GROUP BY record_id) c ON r.id = c.record_id \
             WHERE repository_id IS NOT NULL GROUP BY repository_id",
            self.source, self.corrections
        );
        let query = format!(
            "WITH combined(repository_id,first_at_ms,last_at_ms,input_tokens,cached_input_tokens,output_tokens,reasoning_output_tokens,records) AS \
             ({raw} UNION ALL SELECT repository_id,first_at_ms,last_at_ms,input_tokens,cached_input_tokens,output_tokens,reasoning_output_tokens,records FROM ({})) \
             SELECT repository_id,min(first_at_ms),max(last_at_ms),sum(input_tokens)::BIGINT, \
             sum(cached_input_tokens)::BIGINT,sum(output_tokens)::BIGINT,sum(reasoning_output_tokens)::BIGINT, \
             sum(records)::UBIGINT FROM combined WHERE repository_id IS NOT NULL AND {after} \
             GROUP BY repository_id ORDER BY repository_id LIMIT {limit}",
            self.rollups
        );
        let mut statement = self.connection.prepare(&query).map_err(query_error)?;
        let rows = statement
            .query_map([], |row| {
                let first_observed_at_ms: i64 = row.get(1)?;
                let last_observed_at_ms: i64 = row.get(2)?;
                Ok(RepositoryUsage {
                    id: row.get(0)?,
                    first_observed_at: first_observed_at_ms.div_euclid(1_000),
                    last_observed_at: last_observed_at_ms.div_euclid(1_000),
                    first_observed_at_ms,
                    last_observed_at_ms,
                    totals: UsageTotals {
                        input_tokens: row.get(3)?,
                        cached_input_tokens: row.get(4)?,
                        output_tokens: row.get(5)?,
                        reasoning_output_tokens: row.get(6)?,
                        records: row.get(7)?,
                    },
                })
            })
            .map_err(query_error)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(query_error)
    }
}

pub(crate) fn eligible_corrections(manifest: &crate::UsageManifest) -> String {
    if manifest.expired_correction_ids.is_empty() {
        "true".into()
    } else {
        format!(
            "id NOT IN ({})",
            manifest
                .expired_correction_ids
                .iter()
                .map(|id| quoted(id))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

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

pub(crate) fn parquet_source(
    directory: &Path,
    files: &[impl AsRef<str>],
    columns: &[(&str, &str)],
) -> Result<String> {
    if files.is_empty() {
        return Ok(empty_source(columns));
    }
    let mut paths = Vec::with_capacity(files.len());
    for file in files {
        let file = file.as_ref();
        if Path::new(file).file_name().and_then(|name| name.to_str()) != Some(file) {
            return Err(StorageError::InvalidData(
                "snapshot segment must be a file name".into(),
            ));
        }
        paths.push(quoted(&directory.join(file).to_string_lossy()));
    }
    let names = columns
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(", ");
    let optional = columns
        .iter()
        .copied()
        .filter(|(name, _)| {
            matches!(
                *name,
                "observed_at_ms"
                    | "started_at_ms"
                    | "ended_at_ms"
                    | "rework_of_operation_id"
                    | "process_id"
                    | "agent_id"
                    | "approval_decision"
                    | "approval_source"
                    | "taxonomy_version"
                    | "heartbeat_count"
                    | "retry_of_operation_id"
                    | "context_size"
                    | "cost_provenance"
                    | "actual_billing_micros"
                    | "retry_operations"
                    | "observed_attempts"
                    | "linked_operations"
                    | "work_native_project_id"
                    | "workstream_id"
                    | "work_outcome_id"
                    | "work_binding_start_sequence"
            )
        })
        .collect::<Vec<_>>();
    if optional.is_empty() {
        return Ok(format!(
            "SELECT {names} FROM read_parquet([{}])",
            paths.join(", ")
        ));
    }
    Ok(format!(
        "SELECT {names} FROM (SELECT * FROM read_parquet([{}], union_by_name=true) \
         UNION ALL BY NAME {})",
        paths.join(", "),
        empty_source(&optional)
    ))
}

/// Match Rust's saturating legacy-seconds fallback without overflowing BIGINT.
pub(crate) fn milliseconds_expression(column: &str) -> String {
    format!(
        "COALESCE({column}_ms, CASE WHEN {column} IS NOT NULL THEN CAST(GREATEST({}, LEAST({}, {column}::HUGEINT * 1000)) AS BIGINT) END)",
        i64::MIN,
        i64::MAX
    )
}

pub(crate) fn values_source<T: Serialize>(rows: &[T], columns: &[(&str, &str)]) -> Result<String> {
    if rows.is_empty() {
        return Ok(empty_source(columns));
    }
    let values = rows
        .iter()
        .map(|row| {
            let row = serde_json::to_value(row)?;
            let values = columns
                .iter()
                .map(|(name, ty)| -> Result<String> {
                    let value = match &row[name] {
                        serde_json::Value::String(value) => quoted(value),
                        serde_json::Value::Number(value) => value.to_string(),
                        serde_json::Value::Bool(value) => value.to_string(),
                        serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
                            quoted(&serde_json::to_string(&row[name])?)
                        }
                        _ => "NULL".to_string(),
                    };
                    Ok(format!("{value}::{ty}"))
                })
                .collect::<Result<Vec<_>>>()?
                .join(", ");
            Ok(format!("({values})"))
        })
        .collect::<Result<Vec<_>>>()?
        .join(", ");
    let names = columns
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!("SELECT * FROM (VALUES {values}) AS tail({names})"))
}

pub(crate) fn empty_source(columns: &[(&str, &str)]) -> String {
    let columns = columns
        .iter()
        .map(|(name, ty)| format!("NULL::{ty} AS {name}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("SELECT {columns} WHERE false")
}

pub(crate) fn quoted(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

pub(crate) fn query_error(error: duckdb::Error) -> StorageError {
    StorageError::Columnar(format!("DuckDB snapshot query failed: {error}"))
}

impl duckdb::types::FromSql for crate::UsageOutcome {
    fn column_result(value: duckdb::types::ValueRef<'_>) -> duckdb::types::FromSqlResult<Self> {
        <String as duckdb::types::FromSql>::column_result(value)?
            .parse()
            .map_err(|error: StorageError| duckdb::types::FromSqlError::Other(Box::new(error)))
    }
}

fn indexed_files(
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
        crate::read_cancel::check()?;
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

#[cfg(test)]
#[path = "reader_query_tests.rs"]
pub(crate) mod tests;
