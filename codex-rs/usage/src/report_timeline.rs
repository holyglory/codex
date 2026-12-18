//! Reduce one chat's immutable timeline in a single pass alongside token
//! selection. Raw details stay available for pages and explicit overrides.
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::path::Path;

use duckdb::Connection;
use serde_json::Value;
use serde_json::json;

use super::chat_operations::Operations;
use super::links;
use super::timeline_scan;
use super::timeline_scan::BorrowedOperation;
use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::report_metrics::IntervalAccumulator;
use crate::report_metrics::IntervalObservation;
use crate::report_metrics::IntervalReport;
use crate::review_accelerator::Selection;
use crate::review_accelerator::is_clustered_file;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_state::ReviewOperation;
use crate::review_state::ReviewOperationKind;

pub(super) struct Timeline<'a> {
    thread: &'a str,
    files: &'a [String],
    timelines: Vec<String>,
    excluded: HashSet<u64>,
    range: TimeRange,
    states: &'a [ReviewOperation],
}

pub(super) struct Scan {
    operations: Operations,
    intervals: IntervalReport,
    retry_links: Vec<Value>,
    detail_count: u64,
}

pub(crate) struct Evidence {
    pub(crate) intervals: IntervalReport,
    pub(crate) retry_links: Vec<Value>,
    pub(crate) detail_count: u64,
    pub(crate) model_without_total: u64,
}

impl<'a> Timeline<'a> {
    pub(super) fn select(
        selected: &Selection,
        descriptor: &ReviewProjectionDescriptor,
        files: &'a [String],
        filter: &'a UsageFilter,
        range: TimeRange,
        replacements: &BTreeMap<&str, Vec<u64>>,
        states: &'a [ReviewOperation],
    ) -> Option<Self> {
        let UsageFilter {
            thread_id: Some(thread),
            account_id: None,
            model: None,
            repository_id: None,
            thread_ids: None,
        } = filter
        else {
            return None;
        };
        // Retired statistics and clipped journal rows need the more
        // general joins for work and activity, which have different scopes.
        if !descriptor.operation_rollup_files.is_empty()
            || descriptor.retired_operation_rows != 0
            || !links::overlay_in_window(states, range)
        {
            return None;
        }
        let prefix = files.partition_point(|file| is_clustered_file(file));
        let clusters = &files[..prefix];
        Some(Self {
            thread,
            files,
            timelines: selected.timeline_files(clusters)?,
            excluded: replacements.values().flatten().copied().collect(),
            range,
            states,
        })
    }

    pub(super) fn scan(&self, root: &Path, worker: &Connection) -> Result<Scan> {
        let mut operations = Operations::new(worker, self.range)?;
        let mut intervals = IntervalAccumulator::new(self.range, /*cancellation*/ None);
        let mut retries = BTreeMap::new();
        let mut detail_count = 0;
        let mut visit = |row: BorrowedOperation<'_>| {
            operations.observe(row, |op| {
                if op.kind != "wait" {
                    detail_count += 1;
                    if op.retry_of_operation_id.is_some() || op.rework_of_operation_id.is_some() {
                        // Same LIMIT and ascending NULLS LAST order as RetryEvidence.
                        let key = (op.started_at_ms.is_none(), op.started_at_ms, op.operation_id.to_owned());
                        retries.insert(key, json!({
                            "operationId": op.operation_id, "startedAtMs": op.started_at_ms,
                            "attemptNumber": op.attempt_number, "retryOfOperationId": op.retry_of_operation_id,
                            "reworkOfOperationId": op.rework_of_operation_id,
                        }));
                        if retries.len() > 17 {
                            retries.pop_last();
                        }
                    }
                }
                intervals.observe(IntervalObservation {
                    work: [op.work_native_project_id, op.workstream_id, op.work_outcome_id],
                    phase: op.phase,
                    activity: op.activity,
                    kind: Some(op.kind),
                    owner: op.agent_id.or(op.thread_id),
                    start: op.started_at_ms,
                    end: op.ended_at_ms,
                    weight: 1,
                    retired: false,
                })
            })
        };
        timeline_scan::scan(
            root,
            self.files,
            &self.timelines,
            self.thread,
            &self.excluded,
            self.range,
            &mut visit,
        )?;
        for state in self.states {
            crate::read_cancel::check()?;
            visit(BorrowedOperation {
                operation_id: &state.operation_id,
                kind: match state.kind {
                    ReviewOperationKind::Tool => "tool",
                    ReviewOperationKind::Wait => "wait",
                    ReviewOperationKind::ModelRequest => "model_request",
                    ReviewOperationKind::ModelWarmup => "model_warmup",
                },
                thread_id: state.thread_id.as_deref(),
                repository_id: state.repository_id.as_deref(),
                tool: state.tool.as_deref(),
                phase: state.phase.as_deref(),
                activity: state.activity.as_deref(),
                classification: state.classification.as_deref(),
                outcome: state.outcome.map(crate::UsageOutcome::as_str),
                agent_id: state.agent_id.as_deref(),
                work_native_project_id: state.work_native_project_id.as_deref(),
                workstream_id: state.workstream_id.as_deref(),
                work_outcome_id: state.work_outcome_id.as_deref(),
                response_id: state.response_id.as_deref(),
                started_at_ms: state.started_at_ms,
                ended_at_ms: state.ended_at_ms,
                terminal_observed: state.terminal_observed,
                attempt_number: state.attempt_number,
                retry_of_operation_id: state.retry_of_operation_id.as_deref(),
                rework_of_operation_id: state.rework_of_operation_id.as_deref(),
            })?;
        }
        Ok(Scan {
            operations,
            intervals: intervals.finish()?,
            retry_links: retries.into_values().collect(),
            detail_count,
        })
    }
}

impl Scan {
    pub(super) fn resolve(
        self,
        connection: &Connection,
        root: &Path,
        selected: &Selection,
        descriptor: &ReviewProjectionDescriptor,
    ) -> Result<Option<Evidence>> {
        let model_without_total = self.operations.finish(connection, |ids| {
            crate::read_cancel::check()?;
            if let Some(filter) = selected.operation_filter(root, descriptor) {
                filter.retain_candidates(ids);
            }
            // A positive probe, even a hash collision, must use the exact
            // work lookup. A negative probe proves no out-of-scope work.
            Ok(!ids.is_empty())
        })?;
        Ok(model_without_total.map(|model_without_total| Evidence {
            model_without_total,
            intervals: self.intervals,
            retry_links: self.retry_links,
            detail_count: self.detail_count,
        }))
    }
}
