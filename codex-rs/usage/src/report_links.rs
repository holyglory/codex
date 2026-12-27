//! Work and activity evidence for the immutable token selection.
use duckdb::Connection;

use super::ReportQuery;
use crate::Result;
use crate::TimeRange;
use crate::reader_query::query_error;
use crate::review_aggregate::TOKEN_PREDICATE;
use crate::review_aggregate::work_contribution_source;
use crate::review_state::ReviewOperation;
use crate::review_state::invalid;

const TOKEN_LINKS: &str = "SELECT * FROM report_slice.token_links";

pub(super) enum OperationKeys {
    Identifiers,
    /// Canonical operations expose one globally unique sequence per ID.
    FirstSequence,
}

/// Batched canonical states have already been filtered by dimension.
/// Match the final interval predicate in ReportQuery, including point events
/// exactly at the lower bound. An excluded state may still supply late work.
pub(super) fn overlay_in_window(states: &[ReviewOperation], range: TimeRange) -> bool {
    states.iter().all(|state| in_window(state, range))
}

pub(super) fn in_window(state: &ReviewOperation, range: TimeRange) -> bool {
    state
        .started_at_ms
        .is_none_or(|start| start < range.end_ms())
        && state.ended_at_ms.is_none_or(|end| {
            end > range.start_ms() || (end == range.start_ms() && state.started_at_ms == Some(end))
        })
}

/// The in-window candidate set is shared, but late operations may contribute
/// work only. Resolve response uniqueness separately in these two scopes.
/// Keep the original operation and response IDs for explicit overrides and
/// provider coverage, and the immutable metric row ID for the cost join.
pub(super) fn projection(
    candidates: &str,
    work_columns: &str,
    in_window_overlay: Option<&Connection>,
    work_operations: &str,
    operation_keys: OperationKeys,
) -> Result<String> {
    let keys = "SELECT rowid metric_id,operation_id,response_id,thread_id,observed_at_ms,
                       review_rollup,provider_total_tokens,observation_count,provider_total_unknowns,
                       phase,activity,classification,work_native_project_id,workstream_id,work_outcome_id
                FROM report_slice.token_metrics";
    if let Some(connection) = in_window_overlay {
        let (shared, responses): (bool, bool) = connection
            .query_row(
                "SELECT NOT EXISTS (SELECT 1 FROM work_operation_lookup),
                        EXISTS (SELECT 1 FROM report_slice.token_metrics WHERE response_id IS NOT NULL)
                        AND EXISTS (SELECT 1 FROM selected_operations WHERE response_id IS NOT NULL)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(query_error)?;
        if shared {
            return Ok(shared_projection(keys, responses, operation_keys));
        }
    }
    let work = work_contribution_source(keys, work_operations);
    let linked = with_activity(&work, "SELECT * FROM token_operations");
    Ok(format!(
        "CREATE TABLE report_slice.token_links AS
         WITH token_operations AS MATERIALIZED (
             SELECT {work_columns},phase,activity,classification FROM ({candidates})
         ) SELECT * FROM ({linked})"
    ))
}

/// When the scopes coincide, the two equality joins already restrict both
/// keys to the measurements. Count every operation sharing each response,
/// including those without a direct token reference. Conflicting links
/// suppress work, but the direct operation still owns the activity.
fn shared_projection(keys: &str, responses: bool, operation_keys: OperationKeys) -> String {
    let by_sequence = responses && matches!(operation_keys, OperationKeys::FirstSequence);
    let (sources, joins, work_id, override_id) = if by_sequence {
        // Resolve both references on narrow columns first. Only the chosen
        // sequence needs the work and activity fields, even on a conflict.
        (
            "WITH response_links AS NOT MATERIALIZED (
                SELECT response_id,min(first_sequence) first_sequence
                FROM selected_operations WHERE response_id IS NOT NULL
                GROUP BY response_id HAVING count(*)=1)",
            "LEFT JOIN selected_operations k ON f.operation_id=k.operation_id
             LEFT JOIN response_links l ON f.response_id=l.response_id
             LEFT JOIN selected_operations d ON d.first_sequence=COALESCE(k.first_sequence,l.first_sequence)",
            "CASE WHEN k.first_sequence <> l.first_sequence THEN NULL ELSE d.operation_id END",
            "COALESCE(d.operation_id,f.operation_id)",
        )
    } else if responses {
        (
            // Count every matching operation. Also filter the probe side
            // explicitly so rows without a response can skip the wide
            // work and activity read before the semijoin.
            "WITH response_links AS NOT MATERIALIZED (
                    SELECT response_id,operation_id,work_native_project_id,workstream_id,
                           work_outcome_id,phase,activity,classification
                    FROM (SELECT * FROM selected_operations WHERE response_id IS NOT NULL) o
                    SEMI JOIN (
                        SELECT response_id FROM selected_operations WHERE response_id IS NOT NULL
                        GROUP BY response_id HAVING count(*)=1
                    ) USING (response_id))",
            "LEFT JOIN selected_operations d ON f.operation_id=d.operation_id
             LEFT JOIN response_links l ON f.response_id=l.response_id",
            "CASE WHEN d.operation_id <> l.operation_id THEN NULL
                  ELSE COALESCE(d.operation_id,l.operation_id) END",
            "COALESCE(d.operation_id,l.operation_id,f.operation_id)",
        )
    } else {
        (
            "",
            "LEFT JOIN selected_operations d ON f.operation_id=d.operation_id",
            "d.operation_id",
            "COALESCE(d.operation_id,f.operation_id)",
        )
    };
    let work = ["work_native_project_id", "workstream_id", "work_outcome_id"]
        .map(|column| {
            let resolved = if by_sequence {
                format!(
                    "CASE WHEN k.first_sequence <> l.first_sequence THEN NULL ELSE d.{column} END"
                )
            } else if responses {
                format!(
                    "CASE WHEN d.operation_id <> l.operation_id THEN NULL
                              WHEN d.operation_id IS NULL THEN l.{column} ELSE d.{column} END"
                )
            } else {
                format!("d.{column}")
            };
            format!("IF(f.work_native_project_id IS NOT NULL,f.{column},{resolved}) {column}")
        })
        .join(",");
    let activity = ["phase", "activity", "classification"]
        .map(|column| {
            let resolved = if responses && !by_sequence {
                format!("IF(d.operation_id IS NULL,l.{column},d.{column})")
            } else {
                format!("d.{column}")
            };
            format!("COALESCE(c.{column},{resolved},f.{column},'unknown') {column}")
        })
        .join(",");
    format!(
        "CREATE TABLE report_slice.token_links AS {sources}
         SELECT f.* EXCLUDE (phase,activity,classification,work_native_project_id,workstream_id,work_outcome_id),
                {work},{work_id} work_operation_id,{activity}
         FROM ({keys}) f
         {joins}
         LEFT JOIN selected_classifications c ON {override_id}=c.operation_id"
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
