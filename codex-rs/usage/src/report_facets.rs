//! Bounded report breakdowns over the prepared operation and token selection.
use duckdb::Connection;
use serde_json::Value;
use serde_json::json;

use crate::Result;
use crate::TimeRange;
use crate::report_metrics::background_grouped_interval_metrics;
use crate::report_metrics::finite_interval_metrics;
use crate::report_metrics::grouped_interval_metrics;
use crate::report_query::Materialization;
use crate::report_query::ReportQuery;
use crate::review_aggregate::TOKEN_PREDICATE;
use crate::review_state::invalid;
use crate::review_storage::query_rows;

// Guard malformed unbounded dimensions without replacing named groups by a
// remainder. Ordinary taxonomies fit in full, even with multiple provenances.
const MAX_ACTIVITIES: usize = 16_384;
const HOUR_MS: i64 = crate::HOUR_SECONDS * 1_000;
const MAX_HOURS: usize = 112 * 24;
// Closed phase vocabulary from the capture taxonomy. Unknown classifications
// still count toward measured tokens but do not acquire a guessed phase.
const PHASES: [&str; 5] = [
    "planning",
    "implementation",
    "testing",
    "deployment",
    "reporting",
];

/// Compute sparse hours and activity from the same observation set. Missing
/// provider totals stay unknown even when individual components are present.
pub(crate) fn token_activity(
    query: &ReportQuery,
    range: TimeRange,
    totals: &Value,
    retained: bool,
) -> Result<(Vec<Value>, Option<Vec<Value>>)> {
    let start = range.start_ms();
    let end = range.end_ms();
    let hourly = query.complete_from_sequence == 1
        && start < end
        && end != i64::MAX
        && start % HOUR_MS == 0
        && end.saturating_sub(start) <= HOUR_MS * MAX_HOURS as i64;
    let predicate = TOKEN_PREDICATE;
    let mut fields = String::new();
    let mut measures = String::new();
    let mut grouping = "GROUP BY phase,activity,provenance ORDER BY phase,activity,provenance";
    if hourly {
        let hour =
            format!("f.observed_at_ms - ((f.observed_at_ms % {HOUR_MS} + {HOUR_MS}) % {HOUR_MS})");
        // A retained group stores its first observation. Multiple observations
        // share a provable hour only for a fully included hourly rollup.
        let uncertain = if retained {
            format!(
                "COALESCE(f.observation_count,1)>1 AND (NOT starts_with(f.record_id,'review-rollup:') OR ({hour})::HUGEINT + {HOUR_MS} > {end})"
            )
        } else {
            "false".into()
        };
        fields = format!(
            ", {hour} hour_start, ({uncertain}) uncertain,
            true by_activity,
            COALESCE(f.observation_count,1) observations"
        );
        measures = ", hour_start AS \"startMs\",bool_or(uncertain) uncertain,
            sum(observations)::UBIGINT AS \"observationCount\""
            .into();
        for phase in PHASES {
            measures.push_str(&format!(
                ",sum(measured) FILTER (WHERE phase='{phase}')::UBIGINT AS {phase}"
            ));
        }
        grouping = "GROUP BY GROUPING SETS ((phase,activity,provenance,by_activity),(hour_start))
             HAVING GROUPING(hour_start)=0 OR by_activity
             ORDER BY hour_start NULLS FIRST,phase,activity,provenance";
    }
    let sql = format!(
        "WITH ops AS (SELECT operation_id,response_id,phase,activity,classification FROM ({ops})),
         response_links AS (SELECT response_id, min(operation_id) operation_id,
             min(phase) phase, min(activity) activity, min(classification) classification
             FROM ops WHERE response_id IS NOT NULL GROUP BY response_id HAVING count(*) = 1),
         attributed AS (
             SELECT COALESCE(c.phase,IF(d.operation_id IS NULL,l.phase,d.phase),f.phase,'unknown') phase,
                    COALESCE(c.activity,IF(d.operation_id IS NULL,l.activity,d.activity),f.activity,'unknown') activity,
                    COALESCE(c.classification,IF(d.operation_id IS NULL,l.classification,d.classification),f.classification,'unknown') provenance,
                    f.provider_total_tokens measured,
                    COALESCE(f.provider_total_unknowns,IF(f.provider_total_tokens IS NULL,COALESCE(f.observation_count,1),0)) unknowns
                    {fields}
             FROM (SELECT * FROM ({facts}) WHERE {predicate}) f
             LEFT JOIN ops d ON f.operation_id = d.operation_id
             LEFT JOIN response_links l ON f.response_id = l.response_id
             LEFT JOIN selected_classifications c ON COALESCE(d.operation_id,l.operation_id,f.operation_id) = c.operation_id)
         SELECT phase,activity,provenance,COALESCE(sum(measured),0)::UBIGINT \"measuredTokens\",
                sum(unknowns)::UBIGINT \"unknownObservations\" {measures}
         FROM attributed {grouping}",
        ops = query.activity_operations,
        facts = query.contributions,
    );
    let rows = query_rows::<Value>(
        &query.connection,
        &sql,
        MAX_ACTIVITIES + if hourly { MAX_HOURS } else { 0 },
    )?;
    let mut activities = Vec::new();
    let mut hours = hourly.then(Vec::new);
    for row in rows {
        if row["startMs"].is_null() {
            if activities.len() == MAX_ACTIVITIES {
                return Err(invalid("review row selection exceeds its bounded capacity"));
            }
            activities.push(json!({"phase":row["phase"],"activity":row["activity"],"provenance":row["provenance"],
                "measuredTokens":row["measuredTokens"],"unknownObservations":row["unknownObservations"]}));
        } else if row["uncertain"].as_bool() != Some(false) {
            hours = None;
        } else if let Some(hours) = &mut hours {
            let mut hour = json!({"startMs":row["startMs"],"measuredTokens":row["measuredTokens"],
                "observationCount":row["observationCount"],"unknownObservations":row["unknownObservations"]});
            for phase in PHASES {
                if let Some(value) = row[phase].as_u64() {
                    hour["phases"][phase] = json!(value);
                }
            }
            hours.push(hour);
        }
    }
    // A series is optional. Only publish it when every reported observation,
    // including unknown provider totals, is represented exactly once.
    let hours = hours.filter(|hours| {
        [
            ("measuredTokens", "provider_total"),
            ("observationCount", "observations"),
            ("unknownObservations", "unknown_totals"),
        ]
        .iter()
        .all(|&(key, total)| {
            let sum = hours
                .iter()
                .try_fold(0u64, |sum, hour| sum.checked_add(hour[key].as_u64()?));
            sum.is_some() && sum == totals[total].as_u64()
        })
    });
    Ok((activities, hours))
}

/// Every named group is independently measurable. The legacy row markers
/// describe an individual group, including those beyond the first page.
pub(crate) fn operation_facet(connection: &Connection, groups: &str) -> Result<Vec<Value>> {
    query_rows(
        connection,
        &format!("SELECT *, 1::UBIGINT \"mergedGroups\", false remainder FROM ({groups})"),
        MAX_ACTIVITIES,
    )
}

/// Classify one operation into both its phase and activity. A phase's elapsed
/// time is a union of its own spans, never a sum of overlapping activities.
pub(crate) fn timing_facets(
    query: &ReportQuery,
    range: TimeRange,
) -> Result<(Vec<Value>, Vec<Value>)> {
    let source = format!(
        "WITH spans AS (
            SELECT kind,started_at_ms,ended_at_ms,agent_id,thread_id,phase,activity,
                1::UBIGINT observation_weight,false retired_interval FROM ({operations})
            UNION ALL
            SELECT kind,NULL::BIGINT,NULL::BIGINT,NULL::VARCHAR,thread_id,phase,activity,
                operation_count::UBIGINT,true FROM ({retired}) WHERE operation_count>0
        ) SELECT unnest([to_json([COALESCE(phase,'unknown')])::VARCHAR,
                    to_json([COALESCE(phase,'unknown'),COALESCE(activity,'unknown')])::VARCHAR]) timing_group,
                 * EXCLUDE(phase,activity) FROM spans",
        operations=query.operations,
        retired=query.lifetime_retained_operation_statistics);
    let start = range.start_ms();
    let end = range.end_ms();
    let groups = if query.large_selection {
        finite_interval_metrics(&query.connection, &source, start, end)?
    } else if matches!(query.materialization, Materialization::Background) {
        background_grouped_interval_metrics(
            &query.connection,
            &source,
            start,
            end,
            query.background_cancellation.as_deref(),
        )?
    } else {
        grouped_interval_metrics(&query.connection, &source, start, end)?
    };
    let mut phases = Vec::new();
    let mut activities = Vec::new();
    for (key, metrics) in groups {
        if matches!(key.as_str(), "totals" | "attributed") {
            continue;
        }
        let dimensions: Vec<String> = serde_json::from_str(&key)?;
        match dimensions.as_slice() {
            [phase] => phases.push(json!({"phase":phase,"timing":metrics.value()})),
            [phase, activity] => {
                activities.push(json!({"phase":phase,"activity":activity,"timing":metrics.value()}))
            }
            _ => return Err(invalid("invalid activity timing key")),
        }
    }
    Ok((phases, activities))
}
