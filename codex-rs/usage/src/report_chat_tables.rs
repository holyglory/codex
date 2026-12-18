//! Publish only the small group dictionary and per-measurement references.
//! Keep pricing, provider evidence and captured work in the immutable view.
use duckdb::Connection;

use super::Group;
use super::Match;
use super::Response;
use crate::Result;
use crate::read_cancel::check;
use crate::reader_query::query_error;
use crate::review_state::invalid;

pub(super) fn write(
    connection: &Connection,
    groups: &[Group],
    responses: &[Response],
    links: &[Match],
) -> Result<()> {
    connection
        .execute_batch(
            "CREATE TABLE chat_groups (
                group_id UINTEGER,thread_id VARCHAR,repository_id VARCHAR,tool VARCHAR,
                kind VARCHAR,outcome VARCHAR,phase VARCHAR,activity VARCHAR,classification VARCHAR,
                work_native_project_id VARCHAR,workstream_id VARCHAR,work_outcome_id VARCHAR,
                operation_count UBIGINT,interval_sum_ms UBIGINT,unknown_intervals UBIGINT,
                unfinished UBIGINT,rework_operations UBIGINT,retry_operations UBIGINT,
                observed_attempts UBIGINT,linked_operations UBIGINT);
             CREATE TABLE chat_matches (
                metric_id BIGINT,group_id UINTEGER,provider_operation_id VARCHAR,conflicting BOOLEAN)",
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
    {
        let mut writer = connection.appender("chat_matches").map_err(query_error)?;
        for batch in links.chunks(2048) {
            check()?;
            for link in batch {
                let provider = if let Some(id) = link.provider_only {
                    let (operation, _) = responses[id as usize]
                        .unique
                        .as_ref()
                        .ok_or_else(|| invalid("ambiguous chat response"))?;
                    Some(operation.as_ref())
                } else {
                    None
                };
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
    let written: (usize, usize) = connection
        .query_row(
            "SELECT (SELECT count(*) FROM chat_groups),(SELECT count(*) FROM chat_matches)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(query_error)?;
    if written != (groups.len(), links.len()) {
        return Err(invalid("incomplete chat operation projection"));
    }
    // Resolved operations are already corrected. An unmatched explicit
    // reference can still carry its own override. Conflicts affect inferred
    // work only, never the direct operation's activity or captured work.
    connection
        .execute_batch(
            "CREATE TABLE selected_operation_statistics AS SELECT * EXCLUDE(group_id) FROM chat_groups;
             CREATE TABLE report_slice.token_links AS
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
