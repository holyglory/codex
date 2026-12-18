//! Publish only the small group dictionary and per-measurement references.
//! Keep pricing, provider evidence and captured work in the immutable view.
use std::sync::Arc;

use duckdb::Connection;
use duckdb::arrow::array::Array;
use duckdb::arrow::array::BooleanArray;
use duckdb::arrow::array::Int64Array;
use duckdb::arrow::array::StringArray;
use duckdb::arrow::datatypes::DataType;
use duckdb::arrow::datatypes::Field;
use duckdb::arrow::datatypes::Schema;
use duckdb::arrow::record_batch::RecordBatch;

use super::Group;
use super::Ids;
use super::MAX_METRICS;
use super::Match;
use super::Operations;
use super::Reference;
use crate::Result;
use crate::read_cancel::check;
use crate::reader_query::query_error;
use crate::review_state::invalid;

fn column<T: 'static>(batch: &RecordBatch, index: usize) -> Result<&T> {
    batch
        .column(index)
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| invalid("invalid chat metric column"))
}

pub(super) fn read(
    connection: &Connection,
    operations: &mut Operations,
) -> Result<Option<Vec<Match>>> {
    // Arrow cannot distinguish a failed fetch from EOF. Count the same
    // immutable view, including every unmatched measurement.
    let expected: usize = connection
        .query_row(
            "SELECT count(*) FROM report_slice.token_metrics",
            [],
            |row| row.get(0),
        )
        .map_err(query_error)?;
    if expected > MAX_METRICS {
        return Ok(None);
    }
    let mut links = Vec::with_capacity(expected);
    if expected == 0 {
        return Ok(Some(links));
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("metric_id", DataType::Int64, /*nullable*/ false),
        Field::new("operation_id", DataType::Utf8, /*nullable*/ true),
        Field::new("response_id", DataType::Utf8, /*nullable*/ true),
        Field::new("has_total", DataType::Boolean, /*nullable*/ false),
        Field::new("uncaptured", DataType::Boolean, /*nullable*/ false),
    ]));
    let mut statement = connection
        .prepare(
            "SELECT rowid::BIGINT metric_id,operation_id,response_id,
                    provider_total_tokens IS NOT NULL has_total,
                    work_native_project_id IS NULL uncaptured
             FROM report_slice.token_metrics",
        )
        .map_err(query_error)?;
    for batch in statement.stream_arrow([], schema).map_err(query_error)? {
        check()?;
        if operations.metrics + batch.num_rows() > expected {
            return Err(invalid("unexpected chat metric rows"));
        }
        let metrics = column::<Int64Array>(&batch, /*index*/ 0)?;
        let ids = column::<StringArray>(&batch, /*index*/ 1)?;
        let responses = column::<StringArray>(&batch, /*index*/ 2)?;
        let totals = column::<BooleanArray>(&batch, /*index*/ 3)?;
        let uncaptured = column::<BooleanArray>(&batch, /*index*/ 4)?;
        if metrics.null_count() + totals.null_count() + uncaptured.null_count() != 0 {
            return Err(invalid("missing chat metric identity or coverage"));
        }
        for i in 0..batch.num_rows() {
            if let Some(link) = operations.resolve(Reference {
                operation_id: ids.is_valid(i).then(|| ids.value(i)),
                response_id: responses.is_valid(i).then(|| responses.value(i)),
                total: totals.value(i),
                uncaptured: uncaptured.value(i),
            }) {
                links.push(Match {
                    metric_id: metrics.value(i),
                    group: operations.direct[link.operation as usize].group,
                    provider_only: link.provider_only.then_some(link.operation),
                    conflict: link.conflict,
                });
            }
        }
        if operations.fallback {
            return Ok(None);
        }
    }
    check()?;
    if operations.metrics != expected {
        return Err(invalid("incomplete chat metric stream"));
    }
    Ok(Some(links))
}

pub(super) fn write(
    connection: &Connection,
    groups: &[Group],
    operation_ids: &Ids,
    links: Option<&[Match]>,
) -> Result<()> {
    connection
        .execute_batch(
            "CREATE TABLE chat_groups (
                group_id UINTEGER,thread_id VARCHAR,repository_id VARCHAR,tool VARCHAR,
                kind VARCHAR,outcome VARCHAR,phase VARCHAR,activity VARCHAR,classification VARCHAR,
                work_native_project_id VARCHAR,workstream_id VARCHAR,work_outcome_id VARCHAR,
                operation_count UBIGINT,interval_sum_ms UBIGINT,unknown_intervals UBIGINT,
                unfinished UBIGINT,rework_operations UBIGINT,retry_operations UBIGINT,
                observed_attempts UBIGINT,linked_operations UBIGINT)",
        )
        .map_err(query_error)?;
    {
        let mut writer = connection.appender("chat_groups").map_err(query_error)?;
        for (index, group) in groups.iter().enumerate() {
            if index.is_multiple_of(1024) {
                check()?;
            }
            let d = group.dimensions.each_ref().map(Option::as_deref);
            let c = group.counts;
            writer
                .append_row(duckdb::params![
                    index as u32,
                    d[0],
                    d[1],
                    d[2],
                    d[3],
                    d[4],
                    d[5],
                    d[6],
                    d[7],
                    d[8],
                    d[9],
                    d[10],
                    c[0],
                    c[1],
                    c[2],
                    c[3],
                    c[4],
                    c[5],
                    c[6],
                    c[7]
                ])
                .map_err(query_error)?;
        }
        writer.flush().map_err(query_error)?;
    }
    check()?;
    // Only the explicit link path has to drop its source after the join.
    let relation = if links.is_some() { "TABLE" } else { "VIEW" };
    connection.execute_batch(&format!(
        "CREATE {relation} selected_operation_statistics AS SELECT * EXCLUDE(group_id) FROM chat_groups"
    )).map_err(query_error)?;
    let written: usize = connection
        .query_row(
            "SELECT count(*) FROM selected_operation_statistics",
            [],
            |row| row.get(0),
        )
        .map_err(query_error)?;
    if written != groups.len() {
        return Err(invalid("incomplete chat operation statistics"));
    }
    let Some(links) = links else {
        return check();
    };
    connection
        .execute_batch(
            "CREATE TABLE chat_matches (
            metric_id BIGINT,group_id UINTEGER,provider_operation_id VARCHAR,conflicting BOOLEAN)",
        )
        .map_err(query_error)?;
    {
        let mut writer = connection.appender("chat_matches").map_err(query_error)?;
        for batch in links.chunks(2048) {
            check()?;
            for link in batch {
                let provider = link.provider_only.map(|id| operation_ids.name(id));
                writer
                    .append_row(duckdb::params![
                        link.metric_id,
                        link.group,
                        provider,
                        link.conflict
                    ])
                    .map_err(query_error)?;
            }
        }
        writer.flush().map_err(query_error)?;
    }
    check()?;
    let written: usize = connection
        .query_row("SELECT count(*) FROM chat_matches", [], |row| row.get(0))
        .map_err(query_error)?;
    if written != links.len() {
        return Err(invalid("incomplete chat operation projection"));
    }
    // Resolved operations are already corrected. An unmatched explicit
    // reference can still carry its own override. Conflicts affect inferred
    // work only, never the direct operation's activity or captured work.
    connection
        .execute_batch(
            "CREATE TABLE report_slice.token_links AS
             SELECT f.rowid metric_id,f.operation_id,f.response_id,f.thread_id,f.observed_at_ms,
                    f.review_rollup,f.provider_total_tokens,f.observation_count,f.provider_total_unknowns,
                    CASE WHEN f.work_native_project_id IS NOT NULL THEN f.work_native_project_id
                         WHEN NOT m.conflicting THEN g.work_native_project_id END work_native_project_id,
                    CASE WHEN f.work_native_project_id IS NOT NULL THEN f.workstream_id
                         WHEN NOT m.conflicting THEN g.workstream_id END workstream_id,
                    CASE WHEN f.work_native_project_id IS NOT NULL THEN f.work_outcome_id
                         WHEN NOT m.conflicting THEN g.work_outcome_id END work_outcome_id,
                    CASE WHEN NOT m.conflicting THEN COALESCE(m.provider_operation_id,f.operation_id)
                         END work_operation_id,
                    COALESCE(c.phase,g.phase,f.phase,'unknown') phase,
                    COALESCE(c.activity,g.activity,f.activity,'unknown') activity,
                    COALESCE(c.classification,g.classification,f.classification,'unknown') classification
             FROM report_slice.token_metrics f
             LEFT JOIN chat_matches m ON f.rowid=m.metric_id
             LEFT JOIN chat_groups g ON m.group_id=g.group_id
             LEFT JOIN selected_classifications c ON IF(m.metric_id IS NULL,f.operation_id,NULL)=c.operation_id;
             DROP TABLE chat_matches;
             DROP TABLE chat_groups",
        )
        .map_err(query_error)?;
    check()
}
