//! Token and API-equivalent cost groups for one immutable outcome scope.
use std::collections::BTreeMap;

use serde_json::Value;
use serde_json::json;

use crate::Result;
use crate::report_metrics::CostTotals;
use crate::report_query::ReportQuery;
use crate::review_state::invalid;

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
    pub(super) fn cost_rows(query: &ReportQuery, prepared: &PreparedOutcomeScope) -> String {
        let attributed = &prepared.attributed;
        let assignment = format!(
            "CASE WHEN {attributed} THEN 'group:' || to_json([native_project_id,workstream_id,outcome_id])::VARCHAR ELSE 'unattributed' END"
        );
        // Apply each declaration and price once, then partition the result. A
        // missing stream stays in the scoped totals as unattributed work.
        resolved_facts(query, prepared, &assignment)
    }

    pub(super) fn from_costs(
        costs: &BTreeMap<String, CostTotals>,
        operation_activities: BTreeMap<String, Vec<String>>,
    ) -> Result<Self> {
        let mut breakdown = Self::default();
        for (group, cost) in costs {
            if let Some(key) = group.strip_prefix("membership:") {
                // Memberships supply only the per-outcome activity token
                // counts. The separate cost groups retain full provenance.
                let [bucket, activity]: [String; 2] = serde_json::from_str(key)?;
                let measured = cost.provider_total_tokens;
                let unknown = cost.unknown_token_observations;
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
                let mut row = json!({"phase":phase,"activity":activity});
                row["cost"] = cost.value();
                breakdown.activity_costs.push(row);
            } else {
                breakdown.groups.entry(group.clone()).or_default().cost = Some(cost.value());
            }
        }
        // A tool or wait may have no token record. Use all captured operations,
        // including retained memberships, independently of response links.
        for (bucket, activities) in operation_activities {
            for key in memberships(&bucket) {
                let group = breakdown.groups.entry(key.to_owned()).or_default();
                for activity in &activities {
                    group.activities.entry(activity.clone()).or_default();
                }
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
) -> String {
    let resolved = if prepared.use_captured_bindings {
        format!(
            "WITH resolved AS NOT MATERIALIZED (
                SELECT metric_inputs.* EXCLUDE (work_native_project_id,work_outcome_id),
                       work_native_project_id native_project_id,work_outcome_id outcome_id
                FROM ({work}) metric_inputs
             )
             SELECT *,{assignment} bucket FROM resolved",
            work = query.outcome_measurements(),
        )
    } else {
        format!(
            "WITH declarations AS ({declarations}),
         resolved AS (
             SELECT f.* EXCLUDE (work_native_project_id,workstream_id,work_outcome_id),
                 CASE WHEN direct.operation_id IS NOT NULL THEN direct.native_project_id
                      WHEN linked.operation_id IS NOT NULL THEN linked.native_project_id
                      ELSE f.work_native_project_id END native_project_id,
                 CASE WHEN direct.operation_id IS NOT NULL THEN direct.workstream_id
                      WHEN linked.operation_id IS NOT NULL THEN linked.workstream_id
                      ELSE f.workstream_id END workstream_id,
                 CASE WHEN direct.operation_id IS NOT NULL THEN direct.outcome_id
                      WHEN linked.operation_id IS NOT NULL THEN linked.outcome_id
                      ELSE f.work_outcome_id END outcome_id
             FROM ({work}) f
             LEFT JOIN declarations direct ON direct.operation_id = f.operation_id
             LEFT JOIN declarations linked ON linked.operation_id = f.work_operation_id
         )
         SELECT *,{assignment} bucket FROM resolved",
            declarations = prepared.declarations,
            work = query.outcome_measurements(),
        )
    };
    let scope = &prepared.scope;
    if !query.compressed_metrics {
        return format!("SELECT * FROM ({resolved}) WHERE {scope}");
    }
    // Only the final scoped cost query needs the wide pricing structs.
    // The immutable metric table and its links share the database.
    format!(
        "SELECT m.* EXCLUDE (phase,activity,workstream_id),d.phase,d.activity,d.bucket
         FROM report_slice.token_metrics m
         JOIN (SELECT metric_id,phase,activity,bucket FROM ({resolved}) WHERE {scope}) d
           ON m.rowid=d.metric_id"
    )
}
