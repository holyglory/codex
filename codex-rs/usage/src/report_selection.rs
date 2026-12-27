//! Bounded report selection across the raw record-ID retention boundary.
use std::collections::BTreeMap;
use std::path::Path;

use duckdb::Connection;

use super::Materialization;
use crate::Result;
use crate::TimeRange;
use crate::UsageReader;
use crate::global_review_cancel::GlobalReviewCancellation;
use crate::reader_query::query_error;
use crate::report_metrics::MetricPrices;
use crate::review_aggregate::TOKEN_PREDICATE;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_state::ReviewOperation;
use crate::review_state::invalid;

/// Each published operation has exactly one validated first-sequence address.
/// A journal update replaces that address even if the merged interval no
/// longer overlaps the window. New operations have no address to suppress.
pub(super) fn replacements<'a>(
    descriptor: &'a ReviewProjectionDescriptor,
    states: &[ReviewOperation],
) -> Result<BTreeMap<&'a str, Vec<u64>>> {
    let mut replaced = BTreeMap::<&str, Vec<u64>>::new();
    for state in states {
        if state.first_sequence > descriptor.watermark.sequence {
            continue;
        }
        let address = state
            .first_sequence
            .checked_sub(1)
            .ok_or_else(|| invalid("zero operation sequence"))?
            / REVIEW_PARTITION_SIZE;
        let partition = descriptor
            .partitions
            .iter()
            .find(|partition| partition.partition == address)
            .ok_or_else(|| invalid("missing operation partition for journal update"))?;
        replaced
            .entry(partition.file.as_str())
            .or_default()
            .push(state.first_sequence);
    }
    Ok(replaced)
}

fn checkpoint(connection: &Connection) -> Result<()> {
    connection
        .execute_batch("CHECKPOINT report_slice")
        .map_err(query_error)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ClusterInput {
    Captured,
    Uncorrected,
    Measurements,
}

pub(super) enum MetricStorage {
    Compressed,
    Direct,
}

const PARTITION_ROWS: usize = REVIEW_PARTITION_SIZE as usize;
pub(super) const MAX_OPERATION_FILES: usize = 8;
const MAX_OPERATION_ROWS: usize = MAX_OPERATION_FILES * PARTITION_ROWS;
pub(super) const OPERATION_FACTS: &str = "kind,thread_id,repository_id,worktree_key,tool,phase,activity,classification,outcome,agent_id, \
     work_native_project_id,workstream_id,work_outcome_id,operation_id,response_id, \
     started_at_ms,ended_at_ms,terminal_observed,attempt_number,retry_of_operation_id, \
     rework_of_operation_id";

pub(super) enum OperationWrites {
    Individual,
    Batched,
    CompressedMemory,
}

/// Keep every scan bounded separately. DuckDB writes full row groups of
/// ordinary disk-backed tables before commit, so several inserts can share
/// one checkpoint without keeping the whole history in a transaction.
pub(super) fn materialize_clustered_operations(
    connection: &Connection,
    groups: &[&[String]],
    materialization: Materialization,
    writes: OperationWrites,
    source: impl Fn(&[String], bool) -> Result<String>,
    execute: impl Fn(&str) -> Result<()>,
) -> Result<Vec<String>> {
    let (target, statements) = match writes {
        OperationWrites::Individual => ("selected_operations", 1),
        OperationWrites::Batched => ("selected_operations", 4),
        OperationWrites::CompressedMemory => {
            // These ordinary tables share the worker's bounded buffer
            // pool and spill directory. Commit each scan independently
            // so DuckDB can compress it before reading the next group.
            execute("ATTACH ':memory:' AS operation_batches (COMPRESS)")?;
            ("operation_batches.operation_facts", 1)
        }
    };
    let mut details = Vec::with_capacity(groups.len());
    for batch in groups.chunks(statements) {
        if batch.len() > 1 {
            execute("BEGIN TRANSACTION")?;
        }
        for group in batch {
            let first = details.is_empty();
            if !first {
                crate::duckdb_connection::reset_external_file_cache(connection)?;
            }
            let rows = source(group, first)?;
            let write = if first {
                format!("CREATE {} {target} AS", materialization.table())
            } else {
                format!("INSERT INTO {target} BY NAME")
            };
            let projection = if matches!(writes, OperationWrites::CompressedMemory) {
                // Random operation UUIDs compress poorly as text. Retain the
                // original spelling unless the native value round-trips exactly.
                format!(
                    "SELECT * REPLACE (NULLIF(operation_id,operation_uuid::VARCHAR) AS operation_id)
                     FROM (SELECT {OPERATION_FACTS},TRY_CAST(operation_id AS UUID) AS operation_uuid
                           FROM ({rows}))"
                )
            } else {
                format!("SELECT {OPERATION_FACTS} FROM ({rows})")
            };
            execute(&format!("{write} {projection}"))?;
            details.push(rows);
        }
        // Any statement failure abandons the private connection and rolls
        // back its uncommitted group. No partial candidate can be published.
        if batch.len() > 1 {
            execute("COMMIT")?;
        }
    }
    if matches!(writes, OperationWrites::CompressedMemory) {
        execute(
            "CREATE TEMP VIEW selected_operations AS
             SELECT * EXCLUDE (operation_uuid)
                 REPLACE (COALESCE(operation_id,operation_uuid::VARCHAR) AS operation_id)
             FROM operation_batches.operation_facts",
        )?;
    }
    Ok(details)
}

/// Bound both open Parquet readers and the uncompressed rows since the
/// last checkpoint. A missing count costs a full first-sequence partition.
pub(crate) fn operation_batch_size(
    pending: usize,
    counts: impl IntoIterator<Item = Option<usize>>,
) -> usize {
    let mut available = MAX_OPERATION_ROWS.saturating_sub(pending);
    counts
        .into_iter()
        .take(MAX_OPERATION_FILES)
        .take_while(|count| {
            let rows = count.unwrap_or(PARTITION_ROWS);
            if rows > available {
                return false;
            }
            available -= rows;
            true
        })
        .count()
}

/// A forced checkpoint closes a DuckDB row group. Fill most of a group
/// before checkpointing, reserving room for at least one more file whenever
/// we defer it. The descriptor counts are upper bounds before scope and time
/// predicates, while committed counts tell us the actual rows to carry.
pub(super) fn materialize_operations(
    connection: &Connection,
    files: &[String],
    descriptor: Option<&ReviewProjectionDescriptor>,
    tail_rows: usize,
    batch_source: impl Fn(&[String], bool) -> Result<String>,
) -> Result<()> {
    let counts: BTreeMap<_, _> = descriptor
        .into_iter()
        .flat_map(|descriptor| &descriptor.partitions)
        .map(|partition| (partition.file.as_str(), partition.operation_count as usize))
        .collect();
    // The first statement also inserts the scoped, merged journal tail.
    let mut pending = tail_rows;
    let mut checkpointed = 0_usize;
    let mut start = 0;
    loop {
        let remaining = files[start..]
            .iter()
            .map(|file| counts.get(file.as_str()).copied());
        let end = start + operation_batch_size(pending, remaining);
        if end == start && start < files.len() {
            return Err(invalid("operation batch exceeds its row budget"));
        }
        if start != 0 || end < files.len() {
            crate::duckdb_connection::reset_external_file_cache(connection)?;
        }
        let source = batch_source(&files[start..end], start == 0)?;
        let write = if start == 0 {
            "CREATE TABLE report_slice.operation_facts AS"
        } else {
            "INSERT INTO report_slice.operation_facts BY NAME"
        };
        let insert = format!("{write} SELECT {OPERATION_FACTS} FROM ({source})");
        connection.execute_batch(&insert).map_err(query_error)?;
        // DuckDB can report zero changed rows for CREATE TABLE AS. Measure
        // the committed table itself, including the first batch and tail.
        let total: usize = connection
            .query_row(
                "SELECT count(*) FROM report_slice.operation_facts",
                [],
                |row| row.get(0),
            )
            .map_err(query_error)?;
        pending = total
            .checked_sub(checkpointed)
            .ok_or_else(|| invalid("selected operation count decreased"))?;
        if pending >= MAX_OPERATION_ROWS - PARTITION_ROWS || end == files.len() {
            checkpoint(connection)?;
            checkpointed = total;
            pending = 0;
        }
        if end == files.len() {
            break;
        }
        start = end;
    }
    connection
        .execute_batch(
            "CREATE TEMP VIEW selected_operations AS SELECT * FROM report_slice.operation_facts",
        )
        .map_err(query_error)
}

/// Keep the report's signed arithmetic, including its full unsigned input
/// range, even when uncorrected storage can use native 64-bit counters.
pub(super) fn wide_tokens(source: &str) -> String {
    format!(
        "SELECT * REPLACE (input_tokens::HUGEINT AS input_tokens, \
         cached_input_tokens::HUGEINT AS cached_input_tokens, \
         output_tokens::HUGEINT AS output_tokens, \
         reasoning_output_tokens::HUGEINT AS reasoning_output_tokens) FROM ({source})"
    )
}

/// Keep the journal and the published append in identical column order,
/// including for the narrower measurement projection.
pub(super) fn raw_append(
    directory: &Path,
    files: &[String],
    columns: &[(&str, &str)],
    tail: Option<&str>,
) -> Result<String> {
    let mut rows = crate::reader_query::parquet_source(directory, files, columns)?;
    if let Some(tail) = tail {
        let names = columns
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
            .join(",");
        rows.push_str(&format!(" UNION ALL SELECT {names} FROM ({tail})"));
    }
    Ok(rows)
}

/// Published clusters form a prefix. Raw appends and retained groups follow
/// it, and the journal belongs to the first batch only. Project identical
/// column names in canonical order so duplicate selection can span batches.
pub(super) fn clustered_batch(
    directory: &Path,
    files: &[String],
    columns: &[(&str, &str)],
    tail: Option<&str>,
    input: ClusterInput,
    scope: impl Fn(&str) -> String,
) -> Result<String> {
    let uncorrected = input != ClusterInput::Captured;
    let prefix = files.partition_point(|file| crate::review_accelerator::is_clustered_file(file));
    let (runs, fresh) = files.split_at(prefix);
    let mut parts = Vec::new();
    if !runs.is_empty() {
        let price = if uncorrected {
            "metric_price"
        } else {
            "metric_provenance"
        };
        let mut stored = columns.to_vec();
        for (name, _) in &mut stored {
            match *name {
                "context_size" => *name = "metric_context",
                "cost_provenance" => *name = price,
                _ => {}
            }
        }
        stored.push(("has_measurement", "BOOLEAN"));
        let rows = crate::reader_query::parquet_source(directory, runs, &stored)?;
        parts.push(scope(&format!(
            "SELECT * RENAME (metric_context AS context_size,{price} AS cost_provenance), \
                    {uncorrected} AS price_ready FROM ({rows})"
        )));
    }
    if !fresh.is_empty() || runs.is_empty() || tail.is_some() {
        let rows = raw_append(directory, fresh, columns, tail)?;
        let decoded = crate::report_metrics::decode_metrics(&scope(&rows));
        parts.push(if input == ClusterInput::Measurements {
            crate::report_metrics::resolve_fresh_measurements(&decoded)
        } else {
            decoded
        });
    }
    Ok(parts.join(" UNION ALL BY NAME "))
}

/// The reduced runs contain only measurements and coverage events.
/// The two public query views must share exactly one immutable set of rows.
/// In particular, row IDs used for attribution must not be re-numbered
/// after removing gaps or splitting an append across batches.
pub(super) fn materialize_measurements(
    connection: &Connection,
    sources: impl ExactSizeIterator<Item = Result<String>>,
    cancellation: Option<&GlobalReviewCancellation>,
) -> Result<()> {
    let columns = measurement_columns(/*has_response*/ true);
    // Background reports have no detail pages and no connection-local
    // journal tables. Link through the exact record ID instead of physical
    // row order, so the pinned, prepriced measurements stay in Parquet.
    let batches = sources.len();
    let lazy = cancellation.is_some() && batches == 1;
    for (index, source) in sources.enumerate() {
        if batches > 1 {
            crate::duckdb_connection::reset_external_file_cache(connection)?;
        }
        let source = source?;
        let write = if lazy {
            "CREATE VIEW report_slice.evidence AS"
        } else if index == 0 {
            "CREATE TABLE report_slice.evidence AS"
        } else {
            "INSERT INTO report_slice.evidence BY NAME"
        };
        connection
            .execute_batch(&format!(
                "{write} SELECT {columns} FROM ({source}) WHERE has_measurement"
            ))
            .map_err(query_error)?;
        if let Some(cancellation) = cancellation {
            cancellation.check_stage()?;
        }
    }
    crate::read_cancel::check()?;
    let facts = wide_tokens(
        "SELECT * EXCLUDE(context_size,cost_provenance,actual_billing_micros) FROM report_slice.evidence",
    );
    let metrics =
        crate::report_metrics::resolved_metric_view(if lazy { "record_id" } else { "rowid" });
    connection
        .execute_batch(&format!(
            "CREATE TEMP VIEW selected_contributions AS {facts}; \
             CREATE VIEW report_slice.token_metrics AS {metrics}"
        ))
        .map_err(query_error)
}

/// Only corrected token observations and coverage evidence need wide rows.
/// Count the rest by scanning just the scope and time columns when a prior
/// uniqueness pass has not already counted the complete selection.
pub(super) fn materialize_contributions(
    storage: MetricStorage,
    connection: &Connection,
    batches: &[&[String]],
    selected_count: Option<u64>,
    batch_source: impl Fn(&[String], bool) -> Result<String>,
    measurements: impl Fn(String, bool) -> String,
    cancellation: Option<&GlobalReviewCancellation>,
) -> Result<u64> {
    let check = || {
        cancellation.map_or_else(
            crate::read_cancel::check,
            GlobalReviewCancellation::check_stage,
        )
    };
    // The background database is already disk-backed. Write its ordinary
    // tables directly and let DuckDB checkpoint them as needed.
    let facts_table = if cancellation.is_some() {
        "selected_contributions"
    } else {
        "report_slice.token_facts"
    };
    // A later batch can supply a direct operation ID that makes an earlier
    // response link relevant. Keep all response IDs on the retained rows.
    let columns = measurement_columns(/*has_response*/ true);
    let mut records = selected_count.unwrap_or_default();
    let mut pending = 0_u64;
    let mut expected_facts = 0_u64;
    let mut expected_metrics = 0_u64;
    for (index, group) in batches.iter().enumerate() {
        if batches.len() > 1 && !group.is_empty() {
            crate::duckdb_connection::reset_external_file_cache(connection)?;
        }
        let source = batch_source(group, index == 0)?;
        if selected_count.is_none() {
            // Exact IDs only. Corrections can change evidence membership,
            // but the one-row-per-ID delta join never changes this count.
            let count: u64 = connection
                .query_row(&format!("SELECT count(*) FROM ({source})"), [], |row| {
                    row.get(0)
                })
                .map_err(query_error)?;
            records = records
                .checked_add(count)
                .ok_or_else(|| invalid("selected observation count overflow"))?;
        }
        let rows = measurements(source, index == 0);
        check()?;
        connection
            .execute_batch(&format!(
                "CREATE TEMP TABLE selected_batch AS SELECT {columns},price_ready FROM ({rows})"
            ))
            .map_err(query_error)?;
        check()?;
        let (facts, metrics, ready): (u64, u64, u64) = connection
            .query_row(
                &format!(
                    "SELECT count(*), count(*) FILTER (WHERE {TOKEN_PREDICATE}), \
                     count(*) FILTER (WHERE price_ready) FROM selected_batch"
                ),
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(query_error)?;
        // A duplicate winner can originate in a different batch. Use the
        // provenance of the selected rows, never just the input file names.
        let prices = if ready == facts {
            MetricPrices::Resolved
        } else if ready == 0 {
            MetricPrices::Captured
        } else {
            MetricPrices::Mixed
        };
        let metric_rows =
            crate::report_metrics::typed_context_rows_query("SELECT * FROM selected_batch", prices);
        expected_facts = expected_facts
            .checked_add(facts)
            .ok_or_else(|| invalid("selected evidence count overflow"))?;
        expected_metrics = expected_metrics
            .checked_add(metrics)
            .ok_or_else(|| invalid("selected metric count overflow"))?;
        // Always write each batch. An empty first batch still establishes
        // both schemas. Subsequent empty batches simply insert no rows.
        let write = |table: &str| {
            if index == 0 {
                format!("CREATE TABLE {table} AS")
            } else {
                format!("INSERT INTO {table} BY NAME")
            }
        };
        let write_facts = write(facts_table);
        let write_metrics = write("report_slice.token_metrics");
        check()?;
        connection
            .execute_batch(&format!(
                "{write_facts} SELECT * EXCLUDE (context_size,cost_provenance,actual_billing_micros,price_ready) \
                 FROM selected_batch; \
                 {write_metrics} {metric_rows}"
            ))
            .map_err(query_error)?;
        connection
            .execute_batch("DROP TABLE selected_batch")
            .map_err(query_error)?;
        pending += facts;
        if matches!(storage, MetricStorage::Compressed) && pending >= REVIEW_PARTITION_SIZE {
            checkpoint(connection)?;
            pending = 0;
        }
    }
    if matches!(storage, MetricStorage::Compressed) && pending > 0 {
        checkpoint(connection)?;
    }
    // The full observation count is independent of evidence selection.
    // Never return it alongside partially materialized token or cost data.
    check()?;
    let stored: (u64, u64) = connection
        .query_row(
            &format!(
                "SELECT (SELECT count(*) FROM {facts_table}), \
                        (SELECT count(*) FROM report_slice.token_metrics)"
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(query_error)?;
    if stored != (expected_facts, expected_metrics) {
        return Err(invalid("incomplete selected token or metric evidence"));
    }
    if cancellation.is_none() {
        let facts = wide_tokens("SELECT * FROM report_slice.token_facts");
        connection
            .execute_batch(&format!(
                "CREATE TEMP VIEW selected_contributions AS {facts}"
            ))
            .map_err(query_error)?;
    }
    Ok(records)
}

/// Provider response IDs only serve equality links to operations. A late
/// explicit operation reference can bring another response into scope, so
/// preserve the IDs whenever that indexed lookup could be needed.
pub(super) fn contribution_columns(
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
    Ok(measurement_columns(has_response))
}

pub(super) fn measurement_columns(has_response: bool) -> String {
    let response = if has_response {
        "response_id"
    } else {
        "NULL::VARCHAR AS response_id"
    };
    format!(
        "record_id,observed_at_ms,operation_id,{response},thread_id,repository_id,worktree_key,event,coverage,phase,activity,classification, \
         input_tokens,cached_input_tokens,output_tokens,reasoning_output_tokens,provider_total_tokens, \
         cache_write_input_tokens,missing_observations,observation_count,provider_total_unknowns, \
         cache_write_unknowns,missing_observations_sum,work_native_project_id,workstream_id, \
         work_outcome_id,context_size,cost_provenance,actual_billing_micros"
    )
}

pub(super) struct Selection {
    pub(super) records: u64,
    pub(super) unique: bool,
    pub(super) repeated: bool,
}

pub(super) struct Links {
    pub(super) operations: String,
    pub(super) needs_lookup: bool,
}

/// Keep every matching response, including collisions, until the consumer
/// checks ambiguity. Direct and response references are independent.
pub(super) fn linked_operations(key_probe: Option<&Connection>) -> Result<Links> {
    let (direct, responses, needs_lookup): (bool, bool, bool) = match key_probe {
        Some(connection) => connection
            .query_row(
                &format!(
                    "SELECT count(operation_id)>0, count(response_id)>0,
                     count(*) FILTER (WHERE operation_id IS NOT NULL AND work_native_project_id IS NULL
                         AND ({TOKEN_PREDICATE}))>0 FROM selected_contributions"
                ),
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(query_error)?,
        // The global worker can check operation coverage by row count
        // without reading every measurement just to prune these keys.
        // Keep both predicates and the exact lookup for any missing rows.
        None => (true, true, true),
    };
    let mut keys = Vec::new();
    for (present, field) in [(direct, "operation_id"), (responses, "response_id")] {
        if present {
            keys.push(format!(
                "{field} IN (SELECT {field} FROM selected_contributions WHERE {field} IS NOT NULL)"
            ));
        }
    }
    let predicate = if keys.is_empty() {
        "false".into()
    } else {
        keys.join(" OR ")
    };
    Ok(Links {
        operations: format!("SELECT * FROM selected_operations WHERE {predicate}"),
        needs_lookup,
    })
}

const SAME_HASH: &str = "hash(f.record_id) = k.repeated_digest";

/// Exclude all repeated buckets from every batch. Their winners were
/// determined over the full selection and must enter the result only once.
pub(super) fn deduplicate(source: &str, include_winners: bool) -> String {
    let mut facts =
        format!("SELECT f.* FROM ({source}) f ANTI JOIN contribution_keys k ON {SAME_HASH}");
    if include_winners {
        facts.push_str(" UNION ALL SELECT * FROM repeated_contributions");
    }
    facts
}

/// Count the complete selection before filtering out non-measurement events.
/// The narrow pass avoids sorting every historical row with its full context
/// and cost metadata. A hash can prove uniqueness but never identity.
pub(super) fn select(
    connection: &Connection,
    batches: &[&[String]],
    source: &impl Fn(&[String], bool) -> Result<String>,
    weighted: bool,
    cancellation: Option<&GlobalReviewCancellation>,
) -> Result<Selection> {
    // Keep at most a digest and an optional weight per input while the
    // engine releases each batch's Parquet readers and schema metadata.
    let hashes = |files: &[String], first_batch: bool| -> Result<String> {
        let rows = source(files, first_batch)?;
        let count = if weighted { ",observation_count" } else { "" };
        Ok(format!(
            "SELECT hash(record_id) digest{count} FROM ({rows})"
        ))
    };
    let digest_source = if batches.len() > 1 {
        for (index, group) in batches.iter().enumerate() {
            let write = if index == 0 {
                "CREATE TEMP TABLE candidate_digests AS"
            } else {
                "INSERT INTO candidate_digests"
            };
            if !group.is_empty() {
                crate::duckdb_connection::reset_external_file_cache(connection)?;
            }
            let rows = hashes(group, index == 0)?;
            connection
                .execute_batch(&format!("{write} {rows}"))
                .map_err(query_error)?;
        }
        "SELECT * FROM candidate_digests".into()
    } else {
        hashes(batches[0], /*first_batch*/ true)?
    };
    // A detail row represents one observation. For a retained group we use
    // its actual weight only if the hash bucket contains exactly one row.
    let weight = if weighted {
        "max(COALESCE(observation_count,1))"
    } else {
        "1::UBIGINT"
    };
    // Bound the hash table independently of the number of source files.
    // All copies of an ID and every collision always enter the same shard.
    let shards = if batches.len() > 1 {
        let rows: u64 = connection
            .query_row("SELECT count(*) FROM candidate_digests", [], |row| {
                row.get(0)
            })
            .map_err(query_error)?;
        rows.div_ceil(1_048_576).max(1)
    } else {
        1
    };
    for shard in 0..shards {
        cancellation.map_or_else(
            crate::read_cancel::check,
            GlobalReviewCancellation::check_stage,
        )?;
        let write = if shard == 0 {
            "CREATE TEMP TABLE contribution_keys AS"
        } else {
            "INSERT INTO contribution_keys"
        };
        let predicate = if shards == 1 {
            String::new()
        } else {
            format!("WHERE digest % {shards} = {shard}")
        };
        connection
            .execute_batch(&format!(
                "{write} SELECT CASE WHEN occurrences > 1 THEN digest END repeated_digest, \
                        sum(CASE WHEN occurrences > 1 THEN occurrences ELSE weight END)::UBIGINT records \
                 FROM (SELECT digest, count(*) occurrences, {weight} weight \
                       FROM ({digest_source}) {predicate} GROUP BY digest) \
                 GROUP BY repeated_digest"
            ))
            .map_err(query_error)?;
    }
    if batches.len() > 1 {
        connection
            .execute_batch("DROP TABLE candidate_digests")
            .map_err(query_error)?;
    }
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
            records: singles,
            unique: true,
            repeated: false,
        });
    }

    // Keep distinct colliding IDs and the earliest selected version of each
    // reused ID, even when a later version has a different event type.
    for (index, group) in batches.iter().enumerate() {
        if batches.len() > 1 && !group.is_empty() {
            crate::duckdb_connection::reset_external_file_cache(connection)?;
        }
        let rows = source(group, index == 0)?;
        let write = if index == 0 {
            "CREATE TEMP TABLE repeated_candidates AS"
        } else {
            "INSERT INTO repeated_candidates"
        };
        connection
            .execute_batch(&format!(
                "{write} SELECT f.* FROM ({rows}) f SEMI JOIN contribution_keys k ON {SAME_HASH}"
            ))
            .map_err(query_error)?;
    }
    cancellation.map_or_else(
        crate::read_cancel::check,
        GlobalReviewCancellation::check_stage,
    )?;
    connection
        .execute_batch(
            "CREATE TEMP TABLE repeated_contributions AS SELECT * FROM repeated_candidates \
         QUALIFY row_number() OVER (PARTITION BY record_id ORDER BY source_sequence)=1; \
         DROP TABLE repeated_candidates",
        )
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
        records,
        unique: distinct == repeated,
        repeated: true,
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
    let start = range.start_ms();
    let end = range.end_ms();
    let mut first = i64::MAX;
    let mut last = i64::MIN;
    for batch in crate::review_storage::parquet_batches(
        &reader.root,
        &reader.manifest.token_rollup_files,
        crate::read_cancel::check,
    )? {
        crate::duckdb_connection::reset_external_file_cache(connection)?;
        let rollups = crate::review_storage::parquet_source(&reader.root, batch)?;
        let rollups = crate::review_storage::with_worktree_column(&rollups);
        let query = format!(
            "SELECT min(first_at_ms), max(last_at_ms), \
             bool_or(first_at_ms < {end} AND last_at_ms >= {start} \
                AND (first_at_ms < {start} OR last_at_ms >= {end})) \
             FROM {rollups} r WHERE {predicate}"
        );
        let (low, high, partial): (Option<i64>, Option<i64>, Option<bool>) = connection
            .query_row(&query, [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(query_error)?;
        if partial == Some(true) {
            return Ok(false);
        }
        first = first.min(low.unwrap_or(i64::MAX));
        last = last.max(high.unwrap_or(i64::MIN));
    }
    // Weighted rollups can combine raw files across hours. Prove the whole
    // span is included or excluded, even if it straddles a batch boundary.
    Ok(!weighted || (first >= start && last < end) || last < start || first >= end)
}
