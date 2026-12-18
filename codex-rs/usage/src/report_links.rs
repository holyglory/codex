//! Work and activity evidence for the immutable token selection.
use duckdb::Connection;

use super::ReportQuery;
use crate::Result;
use crate::reader_query::query_error;
use crate::review_aggregate::TOKEN_PREDICATE;
use crate::review_aggregate::work_contribution_source;
use crate::review_state::invalid;

const TOKEN_LINKS: &str = "SELECT * FROM report_slice.token_links";

/// The in-window candidate set is shared, but late operations may contribute
/// work only. Resolve response uniqueness separately in these two scopes.
/// Keep the original operation and response IDs for explicit overrides and
/// provider coverage, and the immutable metric row ID for the cost join.
pub(super) fn projection(
    candidates: &str,
    work_columns: &str,
    work_operations: &str,
) -> String {
    let keys = "SELECT rowid metric_id,operation_id,response_id,thread_id,observed_at_ms,
                       review_rollup,provider_total_tokens,observation_count,provider_total_unknowns,
                       phase,activity,classification,work_native_project_id,workstream_id,work_outcome_id
                FROM report_slice.token_metrics";
    let work = work_contribution_source(keys, work_operations);
    let linked = with_activity(&work, "SELECT * FROM token_operations");
    format!(
        "CREATE TABLE report_slice.token_links AS
         WITH token_operations AS MATERIALIZED (
             SELECT {work_columns},phase,activity,classification FROM ({candidates})
         ) SELECT * FROM ({linked})"
    )
}

/// Every resolution is a left join with at most one match. Check before any
/// scope or declaration can legitimately change the number of measurements.
pub(super) fn check_cardinality(connection: &Connection) -> Result<()> {
    let complete: bool = connection
        .query_row(
            "SELECT (SELECT count(*) FROM report_slice.token_metrics) =
                    (SELECT count(*) FROM report_slice.token_links)",
            [],
            |row| row.get(0),
        )
        .map_err(query_error)?;
    if !complete {
        return Err(invalid("incomplete token attribution"));
    }
    Ok(())
}

fn with_activity(facts: &str, operations: &str) -> String {
    format!(
        "WITH activity_ops AS (SELECT operation_id,response_id,phase,activity,classification FROM ({operations})),
         response_links AS (SELECT response_id,min(operation_id) operation_id,
             min(phase) phase,min(activity) activity,min(classification) classification
             FROM activity_ops WHERE response_id IS NOT NULL GROUP BY response_id HAVING count(*)=1)
         SELECT f.* EXCLUDE (phase,activity,classification),
                COALESCE(c.phase,IF(d.operation_id IS NULL,l.phase,d.phase),f.phase,'unknown') phase,
                COALESCE(c.activity,IF(d.operation_id IS NULL,l.activity,d.activity),f.activity,'unknown') activity,
                COALESCE(c.classification,IF(d.operation_id IS NULL,l.classification,d.classification),f.classification,'unknown') classification
         FROM ({facts}) f
         LEFT JOIN activity_ops d ON f.operation_id=d.operation_id
         LEFT JOIN response_links l ON f.response_id=l.response_id
         LEFT JOIN selected_classifications c ON COALESCE(d.operation_id,l.operation_id,f.operation_id)=c.operation_id"
    )
}

impl ReportQuery {
    pub(crate) fn model_total_inputs(&self) -> &str {
        if self.compressed_metrics {
            TOKEN_LINKS
        } else {
            &self.contributions
        }
    }

    pub(crate) fn work_measurements(&self) -> String {
        if self.compressed_metrics {
            TOKEN_LINKS.to_owned()
        } else {
            let work = self.work_contributions();
            format!("SELECT * FROM ({work}) WHERE {TOKEN_PREDICATE}")
        }
    }

    pub(crate) fn activity_measurements(&self) -> String {
        if self.compressed_metrics {
            return TOKEN_LINKS.to_owned();
        }
        let facts = format!(
            "SELECT *,starts_with(record_id,'review-rollup:') AS review_rollup
             FROM ({}) WHERE {TOKEN_PREDICATE}",
            self.contributions,
        );
        with_activity(&facts, &self.activity_operations)
    }

    pub(crate) fn outcome_measurements(&self) -> String {
        if self.compressed_metrics {
            TOKEN_LINKS.to_owned()
        } else {
            let work = self.with_work_links(&crate::report_metrics::metric_rows(self));
            with_activity(&work, &self.activity_operations)
        }
    }
}
