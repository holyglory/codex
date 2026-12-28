//! Execution unions for explicit work sets. Delivery duration is not inferred.
use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use crate::Result;
use crate::TimeRange;
use crate::reader_query::quoted;
use crate::reader_query::values_source;
use crate::report_metrics::IntervalMetrics;
use crate::report_metrics::interval_metrics;
use crate::report_query::ReportQuery;

#[path = "outcome_breakdown.rs"]
mod outcome_breakdown;
use outcome_breakdown::OutcomeBreakdown;

/// An exceptional operation declaration replaces its captured sparse tuple.
#[derive(Clone, Debug, Serialize)]
pub struct OutcomeTimingContext {
    pub native_project_id: Option<String>,
    pub workstream_id: Option<String>,
    pub outcome_id: Option<String>,
}

/// Independently measured operation sets; their unions cannot be added or subtracted.
#[derive(Clone)]
pub struct OutcomeTimings {
    groups: BTreeMap<String, IntervalMetrics>,
    pub(crate) facets: BTreeMap<String, IntervalMetrics>,
    breakdown: Arc<OutcomeBreakdown>,
}

/// Immutable assignment scope shared by execution timing and token effort.
/// Keeping the declarations and scope predicates together prevents a report
/// from attributing lifecycle and token facts through different bindings.
struct PreparedOutcomeScope {
    use_captured_bindings: bool,
    operations: String,
    declarations: String,
    scope: String,
    attributed: String,
}

impl OutcomeTimings {
    pub(crate) fn total(&self) -> IntervalMetrics {
        self.groups.get("totals").cloned().unwrap_or_default()
    }

    pub(crate) fn total_cost(&self) -> Option<&Value> {
        self.breakdown.total_cost()
    }

    pub(crate) fn activity_costs(&self) -> Vec<Value> {
        self.breakdown.activity_costs()
    }

    /// Fill existing outcome effort fields without changing counts, tokens, or delivery evidence.
    pub fn apply(&self, outcomes: &mut Value) {
        for bucket in ["totals", "attributed", "unattributed"] {
            self.apply_group(&mut outcomes[bucket], bucket);
        }
        if let Some(rows) = outcomes["rows"].as_array_mut() {
            for row in rows {
                let key = format!(
                    "group:{}",
                    json!([
                        row["nativeProjectId"],
                        row["workstreamId"],
                        row["outcomeId"]
                    ])
                );
                self.apply_group(&mut row["effort"], &key);
            }
        }
    }

    fn apply_group(&self, effort: &mut Value, group: &str) {
        let timing = self.groups.get(group).cloned().unwrap_or_default().value();
        for (output, source) in [
            ("activeAgentMs", "activeMs"),
            ("elapsedExecutionMs", "elapsedMs"),
            ("recordedWaitMs", "waitMs"),
        ] {
            effort[output] = timing[source].clone();
        }
        let breakdown = self.breakdown.group(group);
        effort["activities"] = breakdown
            .map(|group| json!(group.activities))
            .unwrap_or_else(|| json!({}));
        effort["cost"] = breakdown
            .and_then(|group| group.cost.clone())
            .unwrap_or_else(crate::report_metrics::empty_cost);
    }
}

fn prepare_scope(
    query: &ReportQuery,
    overrides: &BTreeMap<String, OutcomeTimingContext>,
    workstream: Option<&str>,
) -> Result<PreparedOutcomeScope> {
    if overrides.len() > 256 {
        return Err(crate::review_state::invalid(
            "too many explicit operation timing bindings",
        ));
    }
    let rows = overrides
        .iter()
        .map(|(operation, context)| {
            json!({
                "operation_id":operation,"native_project_id":context.native_project_id,
                "workstream_id":context.workstream_id,"outcome_id":context.outcome_id,
            })
        })
        .collect::<Vec<_>>();
    let declarations = values_source(
        &rows,
        &[
            ("operation_id", "VARCHAR"),
            ("native_project_id", "VARCHAR"),
            ("workstream_id", "VARCHAR"),
            ("outcome_id", "VARCHAR"),
        ],
    )?;
    let scope = workstream.map_or_else(
        || "true".into(),
        |stream| {
            format!(
                "(workstream_id IS NULL OR workstream_id={})",
                quoted(stream)
            )
        },
    );
    let attributed = if workstream.is_some() {
        "outcome_id IS NOT NULL AND workstream_id IS NOT NULL"
    } else {
        "outcome_id IS NOT NULL"
    };
    // Retired detail has no interval endpoints. Completion-hour buckets cannot
    // establish whether execution spanned this window, including lifetime rows.
    let retired = &query.lifetime_retained_operation_statistics;
    let (assignments, join) = if overrides.is_empty() {
        (
            "o.work_native_project_id native_project_id,o.workstream_id,o.work_outcome_id outcome_id",
            "",
        )
    } else {
        (
            "CASE WHEN d.operation_id IS NOT NULL THEN d.native_project_id ELSE o.work_native_project_id END native_project_id,
             CASE WHEN d.operation_id IS NOT NULL THEN d.workstream_id ELSE o.workstream_id END workstream_id,
             CASE WHEN d.operation_id IS NOT NULL THEN d.outcome_id ELSE o.work_outcome_id END outcome_id",
            "LEFT JOIN declarations d USING(operation_id)",
        )
    };
    let operations = format!(
        "WITH declarations AS ({declarations}), operation_sets AS (
            SELECT o.kind,o.started_at_ms,o.ended_at_ms,o.agent_id,o.thread_id,o.phase,o.activity,
                1::UBIGINT observation_weight,false retired_interval,{assignments}
            FROM ({operations}) o {join}
            UNION ALL
            SELECT kind,NULL::BIGINT,NULL::BIGINT,NULL::VARCHAR,thread_id,phase,activity,
                operation_count::UBIGINT,true,work_native_project_id,workstream_id,work_outcome_id
            FROM ({retired}) WHERE operation_count>0
        ) SELECT * FROM operation_sets WHERE {scope}",
        operations = query.operations,
    );
    Ok(PreparedOutcomeScope {
        use_captured_bindings: overrides.is_empty(),
        operations,
        declarations,
        scope,
        attributed: attributed.into(),
    })
}

pub(crate) fn from_query(
    query: &ReportQuery,
    range: TimeRange,
    overrides: &BTreeMap<String, OutcomeTimingContext>,
    workstream: Option<&str>,
) -> Result<OutcomeTimings> {
    let default_scope = overrides.is_empty() && workstream.is_none();
    if default_scope && let Some(timings) = query.default_outcome_timings.get() {
        return Ok(timings.clone());
    }
    if !default_scope {
        query.ensure_token_detail()?;
    }
    let prepared = prepare_scope(query, overrides, workstream)?;
    let operations = format!(
        "SELECT * REPLACE (CASE WHEN {attributed} THEN outcome_id END AS outcome_id)
         FROM ({operations})",
        attributed = prepared.attributed,
        operations = prepared.operations,
    );
    let timing = || {
        crate::report::ReportProfile::preparation().stage("timing_intervals", || {
            interval_metrics(
                &query.connection,
                &operations,
                range,
                query.background_cancellation.as_deref(),
            )
        })
    };
    let rows = OutcomeBreakdown::cost_rows(query, &prepared);
    let packed = query.chat_facets();
    let costs = |connection: &duckdb::Connection| {
        crate::report::ReportProfile::preparation().stage("outcome_costs", || {
            if default_scope && let Some(facets) = packed {
                return Ok(Arc::clone(&facets.costs));
            }
            crate::report_metrics::grouped_costs(connection, &rows)
        })
    };
    // Per-thread metric tables are immutable and shared. Only interval
    // queries need the connection-local operation tables. Keep background
    // checkpoints and non-clustered reads strictly sequential.
    let (intervals, costs) = if default_scope && let Some(timeline) = &query.timeline {
        (timeline.intervals.clone(), costs(&query.connection)?)
    } else if query.parallel_read {
        crate::read_cancel::parallel(&query.connection, timing, costs)?
    } else {
        let intervals = timing()?;
        if let Some(cancellation) = &query.background_cancellation {
            cancellation.check_stage()?;
        }
        (intervals, costs(&query.connection)?)
    };
    let timings = OutcomeTimings {
        groups: intervals.outcomes,
        facets: intervals.facets,
        breakdown: Arc::new(OutcomeBreakdown::from_costs(&costs, intervals.activities)?),
    };
    // Keep one small successful result. Scoped or exceptional requests never
    // read or replace it, and a new prepared query always starts empty.
    if default_scope && timings.groups.len() <= 64 {
        let _ = query.default_outcome_timings.set(timings.clone());
    }
    Ok(timings)
}
