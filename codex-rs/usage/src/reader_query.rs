use std::collections::BTreeMap;
use std::path::Path;

use duckdb::Connection;
use serde::Serialize;

use crate::Result;
use crate::StorageError;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::duckdb_connection::ReadBudget;
use crate::review_storage::parquet_batches;

#[cfg(test)]
use crate::UsageTotals;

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
    ("worktree_key", "VARCHAR"),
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

#[path = "reader_query_aggregate.rs"]
mod aggregate;
#[path = "reader_query_corrections.rs"]
mod corrections;
pub(crate) use corrections::Contribution;
pub(crate) use corrections::for_each_correction_batch;
pub(crate) use corrections::retirement_deltas;
#[path = "reader_query_files.rs"]
mod files;
#[cfg(test)]
use files::indexed_files;
pub(crate) use files::matching_files;
#[path = "reader_query_page.rs"]
mod page;

pub(crate) struct SnapshotQuery<'a> {
    _registration: crate::read_cancel::Registration,
    connection: Connection,
    reader: &'a UsageReader,
    range: TimeRange,
    filter: &'a UsageFilter,
    files: Vec<&'a str>,
    canonical: bool,
    predicate: String,
    tail: String,
}

impl<'a> SnapshotQuery<'a> {
    pub(crate) fn new(
        reader: &'a UsageReader,
        range: TimeRange,
        filter: &'a UsageFilter,
    ) -> Result<Self> {
        crate::read_cancel::check()?;
        let connection =
            crate::duckdb_connection::open_read_in_memory(ReadBudget::Raw).map_err(query_error)?;
        let mut query = Self::from_files(connection, reader, range, filter, &[])?;
        query.files = matching_files(&query.connection, reader, range, filter)?;
        Ok(query)
    }

    fn from_files(
        connection: Connection,
        reader: &'a UsageReader,
        range: TimeRange,
        filter: &'a UsageFilter,
        files: &'a [String],
    ) -> Result<Self> {
        let registration = crate::read_cancel::register(&connection)?;
        let tail = crate::report_query::foreground_tail(
            &connection,
            "raw_tail",
            RECORD_COLUMNS,
            &crate::report_query::canonical_tail(reader, &connection)?,
        )?;
        let predicate = format!(
            "({}) AND effective_observed_at_ms >= {} AND effective_observed_at_ms < {}",
            crate::report_query::dimension_predicate(filter),
            range.start_ms(),
            range.end_ms()
        );
        let manifest = &reader.manifest;
        let checkpoint = crate::JournalCheckpoint {
            sequence: manifest.watermark,
            byte_offset: manifest.journal_byte_offset,
        };
        let canonical = manifest.id_index_file.is_some()
            && crate::load_id_index(&reader.root, manifest.id_index_file.as_deref(), checkpoint)
                .is_ok_and(|index| {
                    index.complete_from_sequence == 1 && index.watermark == checkpoint
                });
        Ok(Self {
            _registration: registration,
            connection,
            reader,
            range,
            filter,
            files: files.iter().map(String::as_str).collect(),
            canonical,
            predicate,
            tail,
        })
    }

    fn source(&self, files: &[&str]) -> Result<String> {
        crate::read_cancel::check()?;
        let input = if files.is_empty() {
            self.tail.clone()
        } else {
            parquet_source(&self.reader.root.join("segments"), files, RECORD_COLUMNS)?
        };
        let (input, dedup) = if self.canonical || files.is_empty() {
            (input, "")
        } else {
            (
                format!("SELECT *, row_number() OVER () AS source_row FROM ({input})"),
                "QUALIFY row_number() OVER (PARTITION BY id ORDER BY source_row) = 1",
            )
        };
        Ok(format!(
            "SELECT *, {} AS effective_observed_at_ms, {} AS effective_ended_at_ms \
             FROM ({input}) r WHERE {} {dedup}",
            milliseconds_expression("observed_at"),
            milliseconds_expression("ended_at"),
            self.predicate
        ))
    }

    /// Keep a single file group alive in DuckDB. Published raw IDs are first-write
    /// immutable and the reader already reconciled its tail with the pinned index.
    /// The older snapshot writer only deduplicated IDs within an hour.
    fn scan<'q>(&'q self, mut visit: impl FnMut(&'q [&'a str], &str) -> Result<()>) -> Result<()> {
        let mut batches =
            parquet_batches(&self.reader.root, &self.files, crate::read_cancel::check)?;
        let multiple = batches.len() > 1;
        let batch_source = |files: &[&str]| {
            if multiple && !files.is_empty() {
                crate::duckdb_connection::reset_external_file_cache(&self.connection)?;
            }
            self.source(files)
        };
        if !self.files.is_empty() && !self.reader.records.is_empty() {
            batches.push(&[]);
        }
        if self.canonical || batches.len() == 1 {
            for files in batches {
                visit(files, &batch_source(files)?)?;
            }
            return Ok(());
        }
        // Resolve source priority across files before applying a detail kind,
        // cursor or aggregate. Keep only the batch number per ID.
        key_windows(
            |window| {
                for (index, files) in batches.iter().enumerate() {
                    let sql = format!(
                        "SELECT id FROM ({}) WHERE {}",
                        batch_source(files)?,
                        window.predicate("id")
                    );
                    let mut statement = self.connection.prepare(&sql).map_err(query_error)?;
                    let rows = statement
                        .query_map([], |row| row.get::<_, String>(0))
                        .map_err(query_error)?;
                    for (n, id) in rows.enumerate() {
                        if n % 1024 == 0 {
                            crate::read_cancel::check()?;
                        }
                        window.insert(
                            id.map_err(query_error)?,
                            index,
                            /*extra*/ 0,
                            |_, _| false,
                        );
                    }
                }
                Ok(())
            },
            |winners| {
                let mut by_batch = BTreeMap::<usize, Vec<String>>::new();
                for (id, (index, _)) in winners {
                    by_batch.entry(index).or_default().push(id);
                }
                for (index, ids) in by_batch {
                    let files = batches[index];
                    let source = batch_source(files)?;
                    for ids in ids.chunks(512) {
                        crate::read_cancel::check()?;
                        let list = ids
                            .iter()
                            .map(|id| quoted(id))
                            .collect::<Vec<_>>()
                            .join(", ");
                        visit(
                            files,
                            &format!("SELECT * FROM ({source}) WHERE id IN ({list})"),
                        )?;
                    }
                }
                Ok(())
            },
        )
    }
}

/// Keep a complete prefix of ordered keys. Eviction only shrinks its upper
/// bound, so a partially seen key cannot re-enter. Replay the pinned inputs
/// past the last complete key only when the working set exceeds the budget.
struct KeyWindow<T> {
    after: Option<String>,
    entries: BTreeMap<String, (T, usize)>,
    bytes: usize,
    more: bool,
}

impl<T> KeyWindow<T> {
    fn predicate(&self, key: &str) -> String {
        self.after.as_ref().map_or_else(
            || "true".into(),
            |after| format!("{key} > {}", quoted(after)),
        )
    }

    fn insert(
        &mut self,
        key: String,
        value: T,
        extra: usize,
        replace: impl FnOnce(&T, &T) -> bool,
    ) {
        const BUDGET: usize = 8 * 1024 * 1024;
        if self.after.as_ref().is_some_and(|after| key <= *after)
            || self.more
                && self
                    .entries
                    .last_key_value()
                    .is_some_and(|(last, _)| key > *last)
        {
            return;
        }
        if let Some((old, bytes)) = self.entries.get(&key) {
            if !replace(old, &value) {
                return;
            }
            self.bytes -= bytes;
        }
        let size = 2 * std::mem::size_of::<(String, T)>() + 64 + key.capacity() + extra;
        self.bytes += size;
        self.entries.insert(key, (value, size));
        while self.bytes > BUDGET && self.entries.len() > 1 {
            if let Some((_, (_, bytes))) = self.entries.pop_last() {
                self.bytes -= bytes;
                self.more = true;
            }
        }
    }
}

fn key_windows<T>(
    mut scan: impl FnMut(&mut KeyWindow<T>) -> Result<()>,
    mut visit: impl FnMut(BTreeMap<String, (T, usize)>) -> Result<()>,
) -> Result<()> {
    let mut after = None;
    loop {
        crate::read_cancel::check()?;
        let mut window = KeyWindow {
            after,
            entries: BTreeMap::new(),
            bytes: 0,
            more: false,
        };
        scan(&mut window)?;
        after = window.entries.last_key_value().map(|(key, _)| key.clone());
        visit(window.entries)?;
        if !window.more {
            return Ok(());
        }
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
                    | "worktree_key"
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
    // Index validation binds the entire derived run to the current
    // operation and measurement schemas. Read one schema for a homogeneous
    // prefix instead of merging every wide Parquet footer at bind time.
    // Canonical files still need their own optional-column handling.
    if optional.is_empty()
        || files
            .iter()
            .all(|file| crate::review_accelerator::is_clustered_file(file.as_ref()))
    {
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

#[cfg(test)]
#[path = "reader_query_tests.rs"]
pub(crate) mod tests;
