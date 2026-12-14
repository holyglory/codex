//! Finite reports that span the raw record-ID retention boundary.
use duckdb::Connection;

use crate::Result;
use crate::TimeRange;
use crate::UsageReader;
use crate::reader_query::query_error;
use crate::review_aggregate::TOKEN_PREDICATE;

/// DuckDB compresses ordinary tables in this private in-memory catalog at
/// checkpoint. It shares the foreground connection's buffer pool and has no
/// backing file or spill directory. Commit each write before checkpointing.
fn store(connection: &Connection, sql: &str) -> Result<()> {
    connection.execute_batch(sql).map_err(query_error)?;
    connection
        .execute_batch("CHECKPOINT report_slice")
        .map_err(query_error)
}

/// Canonical operation files are disjoint. Compress their selected columns
/// directly, before reading another bounded set of partitions. This avoids
/// scanning each Parquet file twice to construct and rejoin a dictionary.
pub(super) fn materialize_operations(
    connection: &Connection,
    files: &[String],
    batch_source: impl Fn(&[String], bool) -> Result<String>,
) -> Result<()> {
    // At most eight 16K-address partitions, typically much less after scope
    // and time clipping. Even an empty file set can have a journal overlay.
    for batch in 0..files.len().div_ceil(8).max(1) {
        let start = batch * 8;
        let source = batch_source(&files[start..files.len().min(start + 8)], batch == 0)?;
        let write = if batch == 0 {
            "CREATE TABLE report_slice.operation_facts AS"
        } else {
            "INSERT INTO report_slice.operation_facts BY NAME"
        };
        store(
            connection,
            &format!(
                "{write} SELECT kind,account_id,thread_id,repository_id,model,tool,phase,activity, \
                 classification,coverage,outcome,agent_id,work_native_project_id,workstream_id, \
                 work_outcome_id,operation_id,source_sequence,response_id,started_at_ms,ended_at_ms, \
                 terminal_observed,attempt_number,retry_of_operation_id,rework_of_operation_id, \
                 work_binding_start_sequence FROM ({source})"
            ),
        )?;
    }
    connection
        .execute_batch(
            "CREATE TEMP VIEW selected_operations AS SELECT * FROM report_slice.operation_facts",
        )
        .map_err(query_error)
}

/// Keep both typed metric inputs and narrow linkage facts from the same
/// corrected selection. Only a single batch carries serialized context/cost.
pub(super) fn materialize_contributions(
    connection: &Connection,
    batches: &[&[String]],
    batch_source: impl Fn(&[String], bool) -> Result<String>,
) -> Result<u64> {
    let metric_rows = crate::report_metrics::context_rows_query("SELECT * FROM selected_batch");
    let evidence = format!(
        "({TOKEN_PREDICATE}) OR event='coverage_gap' \
        OR missing_observations IS NOT NULL OR missing_observations_sum IS NOT NULL"
    );
    let mut records = 0u64;
    let mut pending = 0u64;
    for (index, group) in batches.iter().enumerate() {
        let source = batch_source(group, index == 0)?;
        connection
            .execute_batch(&format!("CREATE TEMP TABLE selected_batch AS {source}"))
            .map_err(query_error)?;
        let (count, kept): (u64, u64) = connection
            .query_row(
                &format!("SELECT count(*), count(*) FILTER (WHERE {evidence}) FROM selected_batch"),
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(query_error)?;
        records = records
            .checked_add(count)
            .ok_or_else(|| crate::review_state::invalid("selected observation count overflow"))?;
        if index == 0 || kept > 0 {
            let write = |table: &str| {
                if index == 0 {
                    format!("CREATE TABLE report_slice.{table} AS")
                } else {
                    format!("INSERT INTO report_slice.{table} BY NAME")
                }
            };
            let facts = write("token_facts");
            let metrics = write("token_metrics");
            connection
                .execute_batch(&format!(
                    "{facts} SELECT * EXCLUDE (context_size,cost_provenance,actual_billing_micros) \
                    FROM selected_batch WHERE {evidence}; \
                 {metrics} {metric_rows}"
                ))
                .map_err(query_error)?;
        }
        connection
            .execute_batch("DROP TABLE selected_batch")
            .map_err(query_error)?;
        pending += kept;
        if pending >= crate::review_state::REVIEW_PARTITION_SIZE {
            connection
                .execute_batch("CHECKPOINT report_slice")
                .map_err(query_error)?;
            pending = 0;
        }
    }
    connection
        .execute_batch("CHECKPOINT report_slice")
        .map_err(query_error)?;
    connection
        .execute_batch(
            "CREATE TEMP VIEW selected_contributions AS SELECT * FROM report_slice.token_facts",
        )
        .map_err(query_error)?;
    Ok(records)
}

/// Bound simultaneous Parquet schemas for tiny publications and keep large
/// compressed runs separate. File sizes only guide batching, never selection.
pub(super) fn batches<'a>(
    root: &std::path::Path,
    files: &'a [String],
) -> Result<Vec<&'a [String]>> {
    const MAX_FILES: usize = 128;
    const TARGET_BYTES: u64 = 4 * 1024 * 1024;
    let mut groups = Vec::new();
    let mut start = 0;
    let mut bytes = 0u64;
    for (index, file) in files.iter().enumerate() {
        let size = crate::review_storage::segment_path(root, file)?
            .metadata()?
            .len();
        if start < index
            && (index - start >= MAX_FILES || bytes.saturating_add(size) > TARGET_BYTES)
        {
            groups.push(&files[start..index]);
            bytes = 0;
            start = index;
        }
        bytes = bytes.saturating_add(size);
    }
    // Empty immutable input can still have journal rows.
    groups.push(&files[start..]);
    Ok(groups)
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
        "record_id,observed_at_ms,operation_id,{response},thread_id,event,coverage,phase,activity,classification, \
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
pub(super) fn linked_operations(connection: &Connection) -> Result<Links> {
    let (direct, responses, needs_lookup): (bool, bool, bool) = connection
        .query_row(
            &format!(
                "SELECT count(operation_id)>0, count(response_id)>0,
            count(*) FILTER (WHERE operation_id IS NOT NULL AND work_native_project_id IS NULL
                AND ({TOKEN_PREDICATE}))>0 FROM selected_contributions"
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(query_error)?;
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
