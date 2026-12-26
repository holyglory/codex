//! Retry links and measured waits from explicit request and timer observations.
use serde_json::Value;

use crate::Result;
use crate::reader_query::query_error;
use crate::report_query::ReportQuery;
use crate::review_storage::query_rows;

pub(crate) const MAX_WAITS: usize = 32;

#[derive(Debug, PartialEq)]
pub(crate) struct RetryEvidence {
    pub(crate) retries: u64,
    pub(crate) attempts: u64,
    pub(crate) waits: Vec<Value>,
    pub(crate) linked_operations: u64,
}

impl RetryEvidence {
    pub(crate) fn read(connection: &duckdb::Connection, source: &str) -> Result<Self> {
        let (retries, attempts, linked_operations) = connection
            .query_row(
                &format!(
                    "SELECT COALESCE(sum(retry_operations),0)::UBIGINT, \
                 COALESCE(sum(observed_attempts),0)::UBIGINT, \
                 COALESCE(sum(COALESCE(linked_operations,rework_operations)),0)::UBIGINT \
                 FROM ({source})"
                ),
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(query_error)?;
        let waits = query_rows::<Value>(
            connection,
            &format!(
                "SELECT COALESCE(tool,'unknown') reason, COALESCE(outcome,'unknown') outcome, \
             sum(operation_count)::UBIGINT count, sum(interval_sum_ms)::UBIGINT \"measuredWaitMs\", \
             sum(unknown_intervals)::UBIGINT \"unknownIntervals\" \
             FROM ({source}) WHERE kind = 'wait' GROUP BY ALL ORDER BY reason,outcome"
            ),
            MAX_WAITS,
        )?;
        Ok(Self {
            retries,
            attempts,
            waits,
            linked_operations,
        })
    }

    pub(crate) fn links(query: &ReportQuery) -> Result<Vec<Value>> {
        if let Some(timeline) = &query.timeline {
            Ok(timeline.retry_links.clone())
        } else {
            let predicate = "kind <> 'wait' AND (retry_of_operation_id IS NOT NULL OR rework_of_operation_id IS NOT NULL)";
            query_rows::<Value>(
                &query.connection,
                &format!(
                    "SELECT operation_id \"operationId\", started_at_ms \"startedAtMs\", \
             attempt_number \"attemptNumber\", retry_of_operation_id \"retryOfOperationId\", \
             rework_of_operation_id \"reworkOfOperationId\" \
             FROM ({}) WHERE {predicate} ORDER BY started_at_ms,operation_id LIMIT 17",
                    query.operations,
                ),
                17,
            )
        }
    }
}
