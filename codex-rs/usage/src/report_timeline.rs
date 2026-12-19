//! Reduce one chat's immutable timeline in a single pass alongside token
//! selection. Raw details stay available for pages and explicit overrides.
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::path::Path;

use duckdb::Connection;
use serde_json::Value;
use serde_json::json;

use super::chat_facets::Facets;
use super::chat_facets::Totals;
use super::chat_operations::GroupCache;
use super::chat_operations::Operations;
use super::links;
use super::packed_metrics;
use super::packed_operations;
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
    intervals: IntervalAccumulator<'static>,
    retry_links: Vec<Value>,
    detail_count: u64,
}

pub(crate) struct Evidence {
    pub(crate) intervals: IntervalReport,
    pub(crate) retry_links: Vec<Value>,
    pub(crate) detail_count: u64,
    pub(crate) model_without_total: u64,
    pub(crate) facets: Option<Facets>,
}

impl BorrowedOperation<'_> {
    pub(super) fn interval(&self) -> IntervalObservation<'_> {
        IntervalObservation {
            work: [
                self.work_native_project_id,
                self.workstream_id,
                self.work_outcome_id,
            ],
            phase: self.phase,
            activity: self.activity,
            kind: Some(self.kind),
            owner: self.agent_id.or(self.thread_id),
            start: self.started_at_ms,
            end: self.ended_at_ms,
            weight: 1,
            retired: false,
        }
    }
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

    pub(super) fn scan(
        &self,
        root: &Path,
        worker: &Connection,
        selected: Option<&Selection>,
        expected: u64,
    ) -> Result<Scan> {
        let mut operations = Operations::new(worker, self.range, expected)?;
        let mut intervals = IntervalAccumulator::new(self.range, /*cancellation*/ None);
        let mut retries = BTreeMap::new();
        let mut detail_count = 0;
        let mut visit = |row: &BorrowedOperation<'_>, group: &mut GroupCache<_>| {
            operations.observe(row, group, |op, timing| {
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
                intervals.observe_grouped(op.interval(), timing)
            })
        };
        let (files, timelines) = if let Some(blocks) =
            selected.and_then(|selected| selected.blocks(root, self.thread, &self.timelines))
        {
            blocks.visit(|block| {
                packed_operations::decode(
                    block,
                    self.thread,
                    &self.excluded,
                    self.range,
                    &mut visit,
                )
            })?;
            (&self.files[self.timelines.len()..], &[][..])
        } else {
            (self.files, &self.timelines[..])
        };
        // Fresh partitions and journal rows have no verified shared tuple.
        let mut visit = |row: BorrowedOperation<'_>| visit(&row, &mut GroupCache::default());
        crate::report::ReportProfile::preparation().stage("operation_partitions", || {
            timeline_scan::scan(
                root,
                files,
                timelines,
                self.thread,
                &self.excluded,
                self.range,
                &mut visit,
            )
        })?;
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
            intervals,
            retry_links: retries.into_values().collect(),
            detail_count,
        })
    }
}

impl Timeline<'_> {
    pub(super) fn reduce(
        &self,
        reader: &crate::UsageReader,
        db: &Connection,
        selected: &Selection,
        descriptor: &ReviewProjectionDescriptor,
        files: &[String],
        fresh: impl FnOnce(&[String]) -> Result<Option<String>>,
    ) -> Result<Option<Evidence>> {
        let root = &reader.root;
        let prefix = files.partition_point(|file| is_clustered_file(file));
        let (clusters, tail) = files.split_at(prefix);
        let Some(blocks) = selected.blocks(root, self.thread, clusters) else {
            return Ok(None);
        };
        let profile = crate::report::ReportProfile::preparation();
        let expected = reader
            .manifest
            .review_counts
            .get(&format!("thread:{}", self.thread))
            .map_or(0, |c| c.operations);
        let scan = profile.stage("packed_operations", || {
            self.scan(root, db, Some(selected), expected)
        })?;
        // The interval union no longer needs the operation dictionary. Sort
        // and merge it while the primary thread uses that index to resolve
        // measurements, without reading any input twice.
        let Scan {
            mut operations,
            intervals,
            retry_links,
            detail_count,
        } = scan;
        let (totals, intervals) = crate::read_cancel::parallel(
            db,
            || {
                let mut totals = Totals::default();
                profile.stage("packed_measurements", || {
                    let mut visit = |row: packed_metrics::BorrowedMetric<'_>| {
                        if self.range.contains_millis(row.observed_at_ms) {
                            totals.observe(&mut operations, row)?;
                        }
                        Ok(())
                    };
                    blocks.visit(|block| packed_metrics::decode(block, &mut visit))?;
                    profile.stage("measurement_partitions", || {
                        if let Some(rows) = fresh(tail)? {
                            packed_metrics::fresh(db, &rows, &mut visit)?;
                        }
                        Ok(())
                    })
                })?;
                Ok(totals)
            },
            |_| intervals.finish(),
        )?;
        let Some(model_without_total) = profile.stage("packed_statistics", || {
            operations.finish_tokens(db, |ids| needs_lookup(root, selected, descriptor, ids))
        })?
        else {
            return Ok(None);
        };
        let facets = profile.stage("packed_costs", || totals.finish(db, self.thread))?;
        Ok(Some(Evidence {
            intervals,
            retry_links,
            detail_count,
            model_without_total,
            facets: Some(facets),
        }))
    }
}

fn needs_lookup(
    root: &Path,
    selected: &Selection,
    descriptor: &ReviewProjectionDescriptor,
    ids: &mut Vec<String>,
) -> Result<bool> {
    crate::read_cancel::check()?;
    if let Some(filter) = selected.operation_filter(root, descriptor) {
        filter.retain_candidates(ids);
    }
    // A positive probe, even a collision, must use the exact work lookup.
    Ok(!ids.is_empty())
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
            needs_lookup(root, selected, descriptor, ids)
        })?;
        let intervals = self.intervals.finish()?;
        Ok(model_without_total.map(|model_without_total| Evidence {
            model_without_total,
            facets: None,
            intervals,
            retry_links: self.retry_links,
            detail_count: self.detail_count,
        }))
    }
}
