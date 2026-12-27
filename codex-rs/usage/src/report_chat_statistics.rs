//! Consume the same bounded, corrected operation groups as the SQL reader.
//! Only the default scope can use these groups. Explicit overrides still
//! need the original operation identities and measurement links.
use std::collections::BTreeMap;

use serde_json::Value;
use serde_json::json;

use super::Facets;
use super::add;
use crate::BoundWorkContext;
use crate::BoundWorkEffort;
use crate::Result;
use crate::ReviewCounts;
use crate::WorkEffort;
use crate::read_cancel::check;
use crate::report_facets::MAX_ACTIVITIES;
use crate::report_facets::MAX_OPERATION_KINDS;
use crate::report_facets::OperationFacets;
use crate::report_retries::MAX_WAITS;
use crate::report_retries::RetryEvidence;
use crate::review_state::invalid;
use crate::work_binding_report::MAX_WORK_ROWS;

/// Keep the same per-result limits as query_rows. Reject excess groups
/// instead of merging or dropping them.
fn accumulate<K: Ord, const N: usize>(
    rows: &mut BTreeMap<K, [u64; N]>,
    key: K,
    values: [u64; N],
    max_rows: usize,
) -> Result<()> {
    let totals = rows.entry(key).or_insert([0; N]);
    for (total, value) in totals.iter_mut().zip(values) {
        add(total, value)?;
    }
    if rows.len() > max_rows {
        return Err(invalid("review row selection exceeds its bounded capacity"));
    }
    Ok(())
}

fn render<K, T>(rows: BTreeMap<K, T>, row: impl Fn(K, T) -> Value) -> Result<Vec<Value>> {
    rows.into_iter()
        .map(|(key, totals)| {
            check()?;
            Ok(row(key, totals))
        })
        .collect()
}

impl Facets {
    pub(crate) fn operation_counts(&self) -> Result<ReviewCounts> {
        let mut totals = ReviewCounts::default();
        for group in &self.groups {
            check()?;
            let [_, repository, _, kind, outcome, phase, activity, ..] =
                group.dimensions.each_ref().map(Option::as_deref);
            let Some(kind) = kind.filter(|&kind| kind != "wait") else {
                continue;
            };
            let [operations, _, unknown_intervals, unfinished, ..] = group.counts;
            let count = |condition| if condition { operations } else { 0 };
            let tool = |name| count(kind == "tool" && outcome == Some(name));
            totals = totals.checked_add(&ReviewCounts {
                operations,
                model_requests: count(kind == "model_request"),
                tools: count(kind == "tool"),
                warmups: count(kind == "model_warmup"),
                unfinished,
                unknown_intervals,
                unclassified: count(phase.is_none() || activity.is_none()),
                missing_repository: count(repository.is_none()),
                tool_completed: tool("completed"),
                tool_failed: tool("failed"),
                tool_blocked: tool("blocked"),
                tool_cancelled: tool("cancelled"),
                tool_incomplete: tool("incomplete"),
            })?;
        }
        Ok(totals)
    }

    pub(crate) fn operation_facets(&self) -> Result<OperationFacets> {
        let counts = self.operation_counts()?;
        let mut kinds = BTreeMap::new();
        let mut activities = BTreeMap::new();
        let mut tools = BTreeMap::new();
        let mut waits = BTreeMap::new();
        let mut interval_sum_ms = 0;
        let mut retries = 0;
        let mut attempts = 0;
        let mut linked_operations = 0;
        let mut rework_operations = 0;
        for group in &self.groups {
            check()?;
            let [
                _,
                _,
                tool,
                kind,
                outcome,
                phase,
                activity,
                classification,
                ..,
            ] = group.dimensions.each_ref().map(Option::as_deref);
            let [n, ms, unknown, _, rework, retry, observed, linked] = group.counts;
            add(&mut retries, retry)?;
            add(&mut attempts, observed)?;
            add(&mut linked_operations, linked)?;
            add(&mut rework_operations, rework)?;
            let Some(kind) = kind else { continue };
            let labels = [tool, outcome].map(|s| s.unwrap_or("unknown"));
            if kind == "wait" {
                accumulate(&mut waits, labels, [n, ms, unknown], MAX_WAITS)?;
                continue;
            }
            add(&mut interval_sum_ms, ms)?;
            accumulate(&mut kinds, kind, [n, ms, unknown], MAX_OPERATION_KINDS)?;
            accumulate(
                &mut activities,
                [phase, activity, classification].map(|s| s.unwrap_or("unknown")),
                [n, ms, unknown, retry, rework],
                MAX_ACTIVITIES,
            )?;
            if kind == "tool" {
                accumulate(&mut tools, labels, [n, ms, unknown], MAX_ACTIVITIES)?;
            }
        }
        Ok(OperationFacets {
            operation_counts: json!({
                "operations":counts.operations, "model_requests":counts.model_requests,
                "tools":counts.tools, "warmups":counts.warmups, "unfinished":counts.unfinished,
                "unknown_intervals":counts.unknown_intervals, "unclassified":counts.unclassified,
                "without_repository":counts.missing_repository, "interval_sum_ms":interval_sum_ms
            }),
            operations: render(kinds, |kind, [n, ms, unknown]| {
                json!({
                    "category":kind,"count":n,"measuredIntervalSumMs":ms,"unknownIntervals":unknown
                })
            })?,
            by_operation_activity: render(
                activities,
                |[phase, activity, provenance], [n, ms, unknown, retry, rework]| {
                    json!({
                        "phase":phase,"activity":activity,"provenance":provenance,"count":n,
                        "retryOperations":retry,"reworkOperations":rework,"measuredIntervalSumMs":ms,
                        "unknownIntervals":unknown,"mergedGroups":1,"remainder":false
                    })
                },
            )?,
            tools: render(tools, |[tool, outcome], [n, ms, unknown]| {
                json!({
                    "tool":tool,"outcome":outcome,"count":n,"measuredIntervalSumMs":ms,
                    "unknownIntervals":unknown,"mergedGroups":1,"remainder":false
                })
            })?,
            retries: RetryEvidence {
                retries,
                attempts,
                linked_operations,
                waits: render(waits, |[reason, outcome], [n, ms, unknown]| {
                    json!({
                        "reason":reason,"outcome":outcome,"count":n,"measuredWaitMs":ms,
                        "unknownIntervals":unknown
                    })
                })?,
            },
            rework_operations,
        })
    }

    pub(crate) fn bound_work_effort(&self) -> Result<Vec<BoundWorkEffort>> {
        let mut rows = BTreeMap::new();
        for group in &self.groups {
            check()?;
            let [thread, _, _, kind, _, _, _, _, project, stream, outcome] =
                group.dimensions.each_ref().map(Option::as_deref);
            let Some(project) = project else { continue };
            let effort = work_row(&mut rows, project, stream, outcome, thread)?;
            let [n, ms, unknown, _, rework, retry, ..] = group.counts;
            add(&mut effort.retry_operations, retry)?;
            add(&mut effort.rework_operations, rework)?;
            if kind == Some("wait") {
                add(&mut effort.recorded_wait_ms, ms)?;
            } else if kind.is_some() {
                add(&mut effort.operations, n)?;
                add(&mut effort.execution_interval_sum_ms, ms)?;
                add(&mut effort.unknown_execution_intervals, unknown)?;
            }
        }
        for ((labels, [measured, unknown, observations]), thread) in
            self.work.iter().zip(&self.work_threads)
        {
            check()?;
            let [Some(project), stream, outcome] = labels.each_ref().map(Option::as_deref) else {
                continue;
            };
            let effort = work_row(&mut rows, project, stream, outcome, thread.as_deref())?;
            add(&mut effort.provider_total_tokens, *measured)?;
            add(&mut effort.unknown_token_observations, *unknown)?;
            add(&mut effort.token_observations, *observations)?;
        }
        Ok(rows.into_values().collect())
    }
}

// DuckDB sorts nulls last in each ascending column. A null is distinct
// from an empty string, including when both are present in one project.
type WorkKey<'a> = (&'a str, bool, Option<&'a str>, bool, Option<&'a str>);

fn work_row<'a, 'b>(
    rows: &'b mut BTreeMap<WorkKey<'a>, BoundWorkEffort>,
    project: &'a str,
    stream: Option<&'a str>,
    outcome: Option<&'a str>,
    thread: Option<&str>,
) -> Result<&'b mut WorkEffort> {
    let key = (
        project,
        stream.is_none(),
        stream,
        outcome.is_none(),
        outcome,
    );
    if rows.len() == MAX_WORK_ROWS && !rows.contains_key(&key) {
        return Err(invalid("review row selection exceeds its bounded capacity"));
    }
    let row = rows.entry(key).or_insert_with(|| BoundWorkEffort {
        context: BoundWorkContext {
            native_project_id: project.to_owned(),
            workstream_id: stream.map(str::to_owned),
            outcome_id: outcome.map(str::to_owned),
            thread_id: thread.map(str::to_owned),
        },
        effort: WorkEffort::default(),
    });
    if row.context.thread_id.as_deref() != thread {
        row.context.thread_id = None;
    }
    Ok(&mut row.effort)
}
