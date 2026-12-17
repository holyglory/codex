//! Token and API-equivalent cost groups for one immutable outcome scope.
use std::collections::BTreeMap;

use serde_json::Value;
use serde_json::json;

use crate::Result;
use crate::report_query::ReportQuery;
use crate::review_state::invalid;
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
        let facts = resolved_facts(query, prepared);
        let attributed = &prepared.attributed;
        let assignment = "CASE WHEN assigned THEN 'group:' || to_json([native_project_id,workstream_id,outcome_id])::VARCHAR ELSE 'unattributed' END";
        // Apply each declaration and price once, then partition the result. A
        // missing stream stays in the scoped totals as unattributed work.
        let rows = format!(
            "WITH scopes AS (
                SELECT *,{attributed} assigned FROM ({facts})
             ), buckets AS (
                SELECT *,{assignment} bucket FROM scopes
             ) SELECT unnest(list_filter([
                    'totals', IF(assigned,'attributed','unattributed'), IF(assigned,bucket,NULL),
                    'activity:' || to_json([phase,activity])::VARCHAR,
                    'membership:' || to_json([bucket,activity])::VARCHAR
                ], lambda k: k IS NOT NULL)) cost_group,* FROM buckets"
        );
        let costs = crate::report_metrics::grouped_costs(&query.connection, &rows)?;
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
               FROM (SELECT *,{attributed} assigned FROM ({operations}))"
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

fn resolved_facts(query: &ReportQuery, prepared: &PreparedOutcomeScope) -> String {
    let work = query.with_work_links(&crate::report_metrics::metric_rows(query));
    format!(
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
         SELECT * FROM resolved
         WHERE {scope}",
        declarations = &prepared.declarations,
        activity_operations = &query.activity_operations,
        scope = &prepared.scope,
    )
}
