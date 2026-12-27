//! Bounded report breakdowns over the prepared operation and token selection.
use std::collections::BTreeMap;

use duckdb::Connection;
use serde_json::Value;
use serde_json::json;

use crate::Result;
use crate::TimeRange;
use crate::reader_query::query_error;
use crate::report::ReportProfile;
use crate::report_query::ReportQuery;
use crate::report_retries::RetryEvidence;
use crate::review_state::invalid;
use crate::review_storage::query_rows;

// Guard malformed unbounded dimensions without replacing named groups by a
// remainder. Ordinary taxonomies fit in full, even with multiple provenances.
pub(crate) const MAX_ACTIVITIES: usize = 16_384;
pub(crate) const MAX_OPERATION_KINDS: usize = 128;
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
pub(crate) fn hourly(range: TimeRange, complete_from_sequence: u64) -> bool {
    let start = range.start_ms();
    let end = range.end_ms();
    complete_from_sequence == 1
        && start < end
        && end != i64::MAX
        && start % HOUR_MS == 0
        && end.saturating_sub(start) <= HOUR_MS * MAX_HOURS as i64
}

/// Request-local aggregates over complete, unretired measurements. An
/// unknown total contributes observations but never a synthetic phase zero.
#[derive(Default)]
pub(crate) struct TokenHours(BTreeMap<i64, TokenHour>);

#[derive(Default)]
struct TokenHour {
    measured: u64,
    observations: u64,
    unknown: u64,
    phases: [Option<u64>; PHASES.len()],
}

impl TokenHours {
    pub(crate) fn observe(
        &mut self,
        at: i64,
        phase: &str,
        measured: Option<u64>,
        observations: u64,
        unknown: u64,
    ) -> Result<()> {
        let overflow = || invalid("review token hour overflow");
        let start = at
            .checked_sub(at.rem_euclid(HOUR_MS))
            .ok_or_else(overflow)?;
        let hour = self.0.entry(start).or_default();
        hour.observations = hour
            .observations
            .checked_add(observations)
            .ok_or_else(overflow)?;
        hour.unknown = hour.unknown.checked_add(unknown).ok_or_else(overflow)?;
        if let Some(value) = measured {
            hour.measured = hour.measured.checked_add(value).ok_or_else(overflow)?;
            if let Some(index) = PHASES.iter().position(|&name| name == phase) {
                let total = hour.phases[index].get_or_insert(0);
                *total = total.checked_add(value).ok_or_else(overflow)?;
            }
        }
        if self.0.len() > MAX_HOURS {
            return Err(overflow());
        }
        Ok(())
    }

    pub(crate) fn into_rows(self) -> Vec<Value> {
        self.0
            .into_iter()
            .map(|(start, hour)| {
                let mut row = json!({"startMs":start,"measuredTokens":hour.measured,
                "observationCount":hour.observations,"unknownObservations":hour.unknown});
                for (phase, value) in PHASES.into_iter().zip(hour.phases) {
                    if let Some(value) = value {
                        row["phases"][phase] = json!(value);
                    }
                }
                row
            })
            .collect()
    }
}

pub(crate) fn token_activity(
    query: &ReportQuery,
    range: TimeRange,
    totals: &Value,
    retained: bool,
) -> Result<(Vec<Value>, Option<Vec<Value>>)> {
    let end = range.end_ms();
    if let Some(facets) = query.chat_facets() {
        return Ok((
            facets.activities.clone(),
            reconciled_hours(facets.hours.clone(), totals),
        ));
    }
    let hourly = hourly(range, query.complete_from_sequence);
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
                "COALESCE(f.observation_count,1)>1 AND (NOT f.review_rollup OR ({hour})::HUGEINT + {HOUR_MS} > {end})"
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
        "WITH attributed AS (
             SELECT f.phase,f.activity,f.classification provenance,
                    f.provider_total_tokens measured,
                    COALESCE(f.provider_total_unknowns,IF(f.provider_total_tokens IS NULL,COALESCE(f.observation_count,1),0)) unknowns
                    {fields}
             FROM ({facts}) f)
         SELECT phase,activity,provenance,COALESCE(sum(measured),0)::UBIGINT \"measuredTokens\",
                sum(unknowns)::UBIGINT \"unknownObservations\" {measures}
         FROM attributed {grouping}",
        facts = query.activity_measurements(),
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
    Ok((activities, reconciled_hours(hours, totals)))
}

// A series is optional. Only publish it when every reported observation,
// including unknown provider totals, is represented exactly once.
fn reconciled_hours(hours: Option<Vec<Value>>, totals: &Value) -> Option<Vec<Value>> {
    hours.filter(|hours| {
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
    })
}

#[derive(Debug, PartialEq)]
pub(crate) struct OperationFacets {
    pub(crate) operation_counts: Value,
    pub(crate) operations: Vec<Value>,
    pub(crate) by_operation_activity: Vec<Value>,
    pub(crate) tools: Vec<Value>,
    pub(crate) retries: RetryEvidence,
    pub(crate) rework_operations: u64,
}

impl OperationFacets {
    pub(crate) fn from_sql(
        connection: &Connection,
        source: &str,
        profile: &ReportProfile<'_>,
    ) -> Result<Self> {
        let operation_counts = profile.stage("operation_counts", || query_rows::<Value>(connection, &format!(
            "SELECT COALESCE(sum(operation_count),0)::UBIGINT operations, \
             COALESCE(sum(operation_count) FILTER (WHERE kind = 'model_request'),0)::UBIGINT model_requests, \
             COALESCE(sum(operation_count) FILTER (WHERE kind = 'tool'),0)::UBIGINT tools, \
             COALESCE(sum(operation_count) FILTER (WHERE kind = 'model_warmup'),0)::UBIGINT warmups, \
             COALESCE(sum(unfinished),0)::UBIGINT unfinished, \
             COALESCE(sum(unknown_intervals),0)::UBIGINT unknown_intervals, \
             COALESCE(sum(operation_count) FILTER (WHERE phase IS NULL OR activity IS NULL),0)::UBIGINT unclassified, \
             COALESCE(sum(operation_count) FILTER (WHERE repository_id IS NULL),0)::UBIGINT without_repository, \
             COALESCE(sum(interval_sum_ms),0)::UBIGINT interval_sum_ms FROM ({source}) WHERE kind <> 'wait'"
        ), 1))?.remove(0);
        let operations = profile.stage("operation_facets", || query_rows::<Value>(
            connection,
            &format!(
                "SELECT kind category, \
             sum(operation_count)::UBIGINT count, COALESCE(sum(interval_sum_ms),0)::UBIGINT \"measuredIntervalSumMs\", \
             sum(unknown_intervals)::UBIGINT \"unknownIntervals\" \
             FROM ({source}) WHERE kind <> 'wait' GROUP BY category ORDER BY category"
            ),
            MAX_OPERATION_KINDS,
        ))?;
        let by_operation_activity = profile.stage("operation_activity", || operation_facet(
            connection,
            &format!(
                "SELECT COALESCE(phase,'unknown') phase, COALESCE(activity,'unknown') activity, \
                 COALESCE(classification,'unknown') provenance, sum(operation_count)::UBIGINT count, \
                 sum(retry_operations)::UBIGINT \"retryOperations\", sum(rework_operations)::UBIGINT \"reworkOperations\", \
                 sum(interval_sum_ms)::UBIGINT \"measuredIntervalSumMs\", \
                 sum(unknown_intervals)::UBIGINT \"unknownIntervals\" \
                 FROM ({source}) WHERE kind <> 'wait' GROUP BY ALL ORDER BY phase,activity,provenance"
            ),
        ))?;
        let tools = profile.stage("tool_facets", || operation_facet(
            connection,
            &format!(
                "SELECT COALESCE(tool,'unknown') tool, COALESCE(outcome,'unknown') outcome, \
                 sum(operation_count)::UBIGINT count, sum(interval_sum_ms)::UBIGINT \"measuredIntervalSumMs\", \
                 sum(unknown_intervals)::UBIGINT \"unknownIntervals\" FROM ({source}) \
                 WHERE kind='tool' GROUP BY ALL ORDER BY tool,outcome"
            ),
        ))?;
        let retries =
            profile.stage("retry_evidence", || RetryEvidence::read(connection, source))?;
        let rework_operations: u64 = profile.stage("rework_counts", || {
            connection
                .query_row(
                    &format!("SELECT COALESCE(sum(rework_operations),0)::UBIGINT FROM ({source})"),
                    [],
                    |row| row.get(0),
                )
                .map_err(query_error)
        })?;
        Ok(Self {
            operation_counts,
            operations,
            by_operation_activity,
            tools,
            retries,
            rework_operations,
        })
    }
}

/// Every named group is independently measurable. The legacy row markers
/// describe an individual group, including those beyond the first page.
fn operation_facet(connection: &Connection, groups: &str) -> Result<Vec<Value>> {
    query_rows(
        connection,
        &format!("SELECT *, 1::UBIGINT \"mergedGroups\", false remainder FROM ({groups})"),
        MAX_ACTIVITIES,
    )
}

/// The interval pass measured each phase independently of its activities.
pub(crate) fn timing_facets(timings: &crate::OutcomeTimings) -> Result<(Vec<Value>, Vec<Value>)> {
    let mut phases = Vec::new();
    let mut activities = Vec::new();
    for (key, metrics) in &timings.facets {
        let dimensions: Vec<String> = serde_json::from_str(key)?;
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
