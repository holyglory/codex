//! Token and API-equivalent cost groups for one immutable outcome scope.
use std::collections::BTreeMap;

use serde_json::Value;
use serde_json::json;

use crate::Result;
use crate::report::ReportProfile;
use crate::report_query::ReportQuery;
use crate::review_state::invalid;
use crate::review_storage::query_error;
use crate::review_storage::query_rows;

use super::PreparedOutcomeScope;

#[derive(Clone, Default)]
pub(super) struct OutcomeBreakdown {
    groups: BTreeMap<String, OutcomeGroup>,
    activity_costs: Vec<Value>,
}

#[derive(Clone, Default)]
pub(super) struct OutcomeGroup {
    pub(super) activities: BTreeMap<String, ActivityTokens>,
    pub(super) cost: Option<Value>,
}

#[derive(Clone, Default, serde::Serialize)]
pub(super) struct ActivityTokens {
    measured: u64,
    exact: Option<u64>,
    unknown: u64,
}

impl OutcomeBreakdown {
    pub(super) fn from_query(query: &ReportQuery, prepared: &PreparedOutcomeScope) -> Result<Self> {
        let attributed = &prepared.attributed;
        let assignment = format!(
            "CASE WHEN {attributed} THEN 'group:' || to_json([native_project_id,workstream_id,outcome_id])::VARCHAR ELSE 'unattributed' END"
        );
        // Apply each declaration and price once, then partition the result. A
        // missing stream stays in the scoped totals as unattributed work.
        let rows = resolved_facts(query, prepared, &assignment)?;
        let costs = ReportProfile::preparation().stage("outcome_costs", || {
            if let Some(cancellation) = &query.background_cancellation {
                cancellation.check_stage()?;
            }
            crate::report_metrics::grouped_costs(&query.connection, &rows)
        })?;
        if let Some(cancellation) = &query.background_cancellation {
            cancellation.check_stage()?;
            query
                .connection
                .execute_batch("DROP TABLE report_slice.cost_dimensions")
                .map_err(query_error)?;
        }
        let mut breakdown = Self::default();
        for (group, cost) in costs {
            if let Some(key) = group.strip_prefix("membership:") {
                let [bucket, activity]: [String; 2] = serde_json::from_str(key)?;
                let measured = cost["providerTotalTokens"]
                    .as_u64()
                    .ok_or_else(|| invalid("missing activity tokens"))?;
                let unknown = cost["unknownTokenObservations"]
                    .as_u64()
                    .ok_or_else(|| invalid("missing activity coverage"))?;
                for key in memberships(&bucket) {
                    let target = breakdown
                        .groups
                        .entry(key.to_owned())
                        .or_default()
                        .activities
                        .entry(activity.clone())
                        .or_default();
                    target.measured = target
                        .measured
                        .checked_add(measured)
                        .ok_or_else(|| invalid("activity tokens overflow"))?;
                    target.unknown = target
                        .unknown
                        .checked_add(unknown)
                        .ok_or_else(|| invalid("activity coverage overflow"))?;
                    target.exact = (target.unknown == 0).then_some(target.measured);
                }
            } else if let Some(key) = group.strip_prefix("activity:") {
                let [phase, activity]: [String; 2] = serde_json::from_str(key)?;
                breakdown
                    .activity_costs
                    .push(json!({"phase":phase,"activity":activity,"cost":cost}));
            } else {
                breakdown.groups.entry(group).or_default().cost = Some(cost);
            }
        }
        // A tool or wait may have no token record. Use all captured operations,
        // including retained memberships, independently of response links.
        #[derive(serde::Deserialize)]
        struct Membership {
            bucket: String,
            activity: String,
        }
        let operations = &prepared.operations;
        let sql = format!(
            "SELECT DISTINCT {assignment} bucket, COALESCE(activity,'unknown') activity
               FROM ({operations})"
        );
        for row in query_rows::<Membership>(&query.connection, &sql, /*max_rows*/ 262_144)? {
            for key in memberships(&row.bucket) {
                breakdown
                    .groups
                    .entry(key.to_owned())
                    .or_default()
                    .activities
                    .entry(row.activity.clone())
                    .or_default();
            }
        }
        Ok(breakdown)
    }

    pub(super) fn group(&self, key: &str) -> Option<&OutcomeGroup> {
        self.groups.get(key)
    }

    pub(super) fn total_cost(&self) -> Option<&Value> {
        self.groups
            .get("totals")
            .and_then(|group| group.cost.as_ref())
    }

    pub(super) fn activity_costs(&self) -> Vec<Value> {
        self.activity_costs.clone()
    }
}

fn memberships(bucket: &str) -> impl Iterator<Item = &str> {
    ["totals", bucket]
        .into_iter()
        .chain((bucket != "unattributed").then_some("attributed"))
}

fn resolved_facts(
    query: &ReportQuery,
    prepared: &PreparedOutcomeScope,
    assignment: &str,
) -> Result<String> {
    let profile = ReportProfile::preparation();
    // The publisher owns an immutable, disk-backed token_metrics table. Resolve
    // work and activity links in separate queries so neither holds the other's
    // hash tables or the per-request pricing structs. The row ID is used only
    // on this connection, with no writes to the metric table between scans.
    let work = if let Some(cancellation) = &query.background_cancellation {
        let keys = "SELECT rowid metric_id,operation_id,response_id,phase,activity,classification,
                        work_native_project_id,workstream_id,work_outcome_id
                    FROM report_slice.token_metrics";
        let links = query.with_work_links(keys);
        profile.stage("outcome_work_links", || {
            cancellation.check_stage()?;
            query
                .connection
                .execute_batch(&format!(
                    "CREATE OR REPLACE TABLE report_slice.cost_work AS {links}"
                ))
                .map_err(query_error)
        })?;
        "SELECT * FROM report_slice.cost_work".to_owned()
    } else {
        query.with_work_links(&crate::report_metrics::metric_rows(query))
    };
    let resolved = format!(
        "WITH work AS ({work}),
         declarations AS ({declarations}),
         ops AS (SELECT operation_id,response_id,phase,activity,classification
                 FROM ({activity_operations})),
         response_links AS (
             SELECT response_id,min(operation_id) operation_id,
                 min(phase) phase,min(activity) activity,min(classification) classification
             FROM ops WHERE response_id IS NOT NULL
             GROUP BY response_id HAVING count(*) = 1
         ),
         resolved AS (
             SELECT f.* EXCLUDE (work_native_project_id,workstream_id,work_outcome_id,phase,activity,classification),
                 CASE WHEN direct.operation_id IS NOT NULL THEN direct.native_project_id
                      WHEN linked.operation_id IS NOT NULL THEN linked.native_project_id
                      ELSE f.work_native_project_id END native_project_id,
                 CASE WHEN direct.operation_id IS NOT NULL THEN direct.workstream_id
                      WHEN linked.operation_id IS NOT NULL THEN linked.workstream_id
                      ELSE f.workstream_id END workstream_id,
                 CASE WHEN direct.operation_id IS NOT NULL THEN direct.outcome_id
                      WHEN linked.operation_id IS NOT NULL THEN linked.outcome_id
                      ELSE f.work_outcome_id END outcome_id,
                 COALESCE(c.phase,IF(op.operation_id IS NULL,links.phase,op.phase),f.phase,'unknown') phase,
                 COALESCE(c.activity,IF(op.operation_id IS NULL,links.activity,op.activity),f.activity,'unknown') activity,
                 COALESCE(c.classification,IF(op.operation_id IS NULL,links.classification,op.classification),f.classification,'unknown') classification
             FROM work f
             LEFT JOIN declarations direct ON direct.operation_id = f.operation_id
             LEFT JOIN declarations linked ON linked.operation_id = f.work_operation_id
             LEFT JOIN ops op ON f.operation_id = op.operation_id
             LEFT JOIN response_links links ON f.response_id = links.response_id
             LEFT JOIN selected_classifications c ON COALESCE(op.operation_id,links.operation_id,f.operation_id) = c.operation_id
         )
         SELECT *,{assignment} bucket FROM resolved",
        declarations = &prepared.declarations,
        activity_operations = &query.activity_operations,
    );
    let scope = &prepared.scope;
    let Some(cancellation) = &query.background_cancellation else {
        return Ok(format!("SELECT * FROM ({resolved}) WHERE {scope}"));
    };
    profile.stage("outcome_activity_links", || {
        cancellation.check_stage()?;
        query
            .connection
            .execute_batch(&format!(
                "CREATE OR REPLACE TABLE report_slice.cost_dimensions AS
                SELECT metric_id,bucket,workstream_id,phase,activity FROM ({resolved})"
            ))
            .map_err(query_error)?;
        // All resolutions are left joins. Check their one-to-one cardinality
        // against the original before applying any requested workstream filter.
        cancellation.check_stage()?;
        let complete: bool = query
            .connection
            .query_row(
                "SELECT (SELECT count(*) FROM report_slice.token_metrics) =
                    (SELECT count(*) FROM report_slice.cost_dimensions)",
                [],
                |row| row.get(0),
            )
            .map_err(query_error)?;
        if !complete {
            return Err(invalid("incomplete outcome cost dimensions"));
        }
        cancellation.check_stage()?;
        query
            .connection
            .execute_batch("DROP TABLE report_slice.cost_work")
            .map_err(query_error)
    })?;
    Ok(format!(
        "SELECT m.* EXCLUDE (phase,activity,workstream_id),d.phase,d.activity,d.bucket
         FROM report_slice.token_metrics m
         JOIN (SELECT * FROM report_slice.cost_dimensions WHERE {scope}) d ON m.rowid=d.metric_id"
    ))
}
