//! Reduce a chat or explicit chat tree in a single pass alongside token
//! selection. Raw details stay available for pages and explicit overrides.
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::path::Path;

use duckdb::Connection;
use serde_json::Value;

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
use crate::review_accelerator::Blocks;
use crate::review_accelerator::Selection;
use crate::review_accelerator::is_clustered_file;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_state::ReviewOperation;
use crate::review_state::ReviewOperationKind;

#[path = "report_timeline_prefix.rs"]
mod prefix;
use prefix::Rollup;
pub(crate) use prefix::build_chat_prefix;
pub(crate) use prefix::checkpoint_aliases;

// Two independent lanes can retain at most 128 MiB of block payloads in
// total. Larger scopes fall back to streaming on the original pins.
const READ_AHEAD_BYTES: usize = 64 << 20;

struct Prepared<'a> {
    blocks: Blocks<'a>,
    rows: Option<Vec<Vec<(&'a str, bytes::Bytes)>>>,
}

#[derive(Default)]
struct OperationReads<'a> {
    packed: Option<Prepared<'a>>,
    partitions: Option<timeline_scan::Partitions<'a>>,
}

// A direct chat can have just one uncovered family. None here means
// there are no packed files left in that family, not a failed read.
struct PrefixReads<'a> {
    operations: OperationReads<'a>,
    measurements: Option<Prepared<'a>>,
}

pub(super) struct Timeline<'a> {
    thread: &'a str,
    filter: &'a UsageFilter,
    files: &'a [String],
    timelines: Vec<String>,
    excluded: HashSet<u64>,
    range: TimeRange,
    states: &'a [ReviewOperation],
    omitted_operations: HashSet<&'a str>,
    omitted_responses: HashSet<&'a str>,
}

#[derive(Clone, Copy)]
pub(crate) struct Scope<'a> {
    pub(crate) thread: &'a str,
    filter: &'a UsageFilter,
}

impl<'a> Scope<'a> {
    pub(crate) fn select(reader: &crate::UsageReader, filter: &'a UsageFilter) -> Option<Self> {
        let UsageFilter {
            thread_id,
            thread_ids,
            account_id: None,
            model: None,
            repository_id: None,
            worktree_keys: None,
            include_unassigned: None | Some(true),
        } = filter
        else {
            return None;
        };
        let thread = match (thread_id, thread_ids) {
            (Some(id), None) => id,
            (None, Some(ids)) if ids.len() <= 4096 => {
                // Choose one checkpoint by cost only. Membership always
                // comes from the exact pinned set, including journal rows.
                let mut records = 0u64;
                let mut bytes = 0usize;
                let mut largest = None;
                for id in ids {
                    let n = reader
                        .manifest
                        .thread_totals
                        .get(id)
                        .map_or(0, |row| row.records);
                    records = records.checked_add(n)?;
                    bytes = bytes.checked_add(id.len())?;
                    if records > 4 << 20 || bytes > 256 << 10 {
                        return None;
                    }
                    largest = largest.max(Some((n, id)));
                }
                largest?.1
            }
            _ => return None,
        };
        Some(Self { thread, filter })
    }
}

pub(super) struct Scan {
    operations: Operations,
    intervals: IntervalAccumulator<'static>,
    retry_links: Vec<Value>,
    detail_count: u64,
}

struct Measured {
    operations: Operations,
    late_operations: Vec<ReviewOperation>,
    intervals: IntervalReport,
    retry_links: Vec<Value>,
    detail_count: u64,
    totals: Totals,
    covered: usize,
}

pub(crate) struct Evidence {
    #[cfg(test)]
    pub(crate) reused_measurements: usize,
    pub(crate) intervals: IntervalReport,
    pub(crate) retry_links: Vec<Value>,
    pub(crate) detail_count: u64,
    pub(crate) model_without_total: u64,
    pub(crate) facets: Option<Facets>,
    pub(super) late_operations: Vec<ReviewOperation>,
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
        scope: Scope<'a>,
        range: TimeRange,
        replacements: &BTreeMap<&str, Vec<u64>>,
        states: &'a [ReviewOperation],
    ) -> Option<Self> {
        if !descriptor.operation_rollup_files.is_empty() || descriptor.retired_operation_rows != 0 {
            return None;
        }
        // All journal replacements shadow their immutable addresses. Only
        // in-window states count toward activity. Others may still supply
        // work or change response uniqueness, so retain their exact keys.
        let mut omitted_operations = HashSet::new();
        let mut omitted_responses = HashSet::new();
        for state in states
            .iter()
            .filter(|state| !links::in_window(state, range))
        {
            omitted_operations.insert(state.operation_id.as_str());
            omitted_responses.extend(state.response_id.as_deref());
        }
        let prefix = files.partition_point(|file| is_clustered_file(file));
        let clusters = &files[..prefix];
        Some(Self {
            thread: scope.thread,
            filter: scope.filter,
            files,
            timelines: selected.timeline_files(clusters)?,
            excluded: replacements.values().flatten().copied().collect(),
            range,
            states,
            omitted_operations,
            omitted_responses,
        })
    }

    pub(super) fn requires_packed_links(&self) -> bool {
        !self.omitted_operations.is_empty()
    }

    pub(super) fn scan(
        &self,
        root: &Path,
        worker: &Connection,
        selected: Option<&Selection>,
        expected: u64,
    ) -> Result<Scan> {
        let mut rollup = Rollup::new(Operations::new(worker, self.range, expected)?, self.range);
        self.extend(
            root,
            selected,
            /*covered*/ 0,
            &mut rollup,
            OperationReads::default(),
        )?;
        Ok(rollup.into_scan())
    }

    fn extend(
        &self,
        root: &Path,
        selected: Option<&Selection>,
        covered: usize,
        rollup: &mut Rollup,
        reads: OperationReads<'_>,
    ) -> Result<()> {
        let (remaining, skip) = self.uncovered(&self.timelines, covered);
        let members = self.filter.thread_ids.as_ref();
        let prepared = if reads.packed.is_some() {
            reads.packed
        } else if let Some(blocks) = selected.and_then(|s| s.blocks(root, self.thread, remaining)) {
            let buffered = if let Some(ids) = members.filter(|ids| ids.len() > 1) {
                crate::report::ReportProfile::preparation().stage("tree_operation_read", || {
                    blocks.read_ahead(
                        Some(ids),
                        skip,
                        READ_AHEAD_BYTES,
                        crate::read_cancel::scoped_check(),
                    )
                })?
            } else {
                None
            };
            Some(Prepared {
                blocks,
                rows: buffered,
            })
        } else {
            None
        };
        let (files, timelines) = if let Some(Prepared { blocks, rows }) = prepared {
            blocks.visit_prepared(members, skip, rows, |thread, block| {
                packed_operations::decode(
                    block,
                    thread,
                    &self.excluded,
                    self.range,
                    &mut |_, row, group| rollup.observe(row, group),
                )
            })?;
            (&self.files[self.timelines.len()..], &[][..])
        } else {
            if skip != 0 {
                return Err(crate::review_state::invalid(
                    "missing descendant timeline blocks",
                ));
            }
            (&self.files[covered..], remaining)
        };
        // Fresh partitions and journal rows have no verified shared tuple.
        let mut visit =
            |row: BorrowedOperation<'_>| rollup.observe(&row, &mut GroupCache::default());
        crate::report::ReportProfile::preparation().stage("operation_partitions", || {
            if let Some(partitions) = reads.partitions {
                return partitions.visit(files, &mut visit);
            }
            timeline_scan::scan(
                root,
                files,
                timelines,
                self.filter,
                &self.excluded,
                self.range,
                &mut visit,
            )
        })?;
        for state in self.states {
            crate::read_cancel::check()?;
            if self
                .omitted_operations
                .contains(state.operation_id.as_str())
            {
                continue;
            }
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
        Ok(())
    }
}

impl Timeline<'_> {
    // For a single thread avoid even opening covered files. Other members
    // still require every run, excluding just the saved thread's blocks.
    fn uncovered<'a>(&self, files: &'a [String], covered: usize) -> (&'a [String], usize) {
        if self
            .filter
            .thread_ids
            .as_ref()
            .is_some_and(|ids| ids.len() > 1)
        {
            (files, covered)
        } else {
            (&files[covered..], 0)
        }
    }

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
        let profile = crate::report::ReportProfile::preparation();
        // Checkpoints have neither per-hour breakdowns nor every raw link.
        // Revisit each selected measurement when either is required.
        let hourly = crate::report_facets::hourly(self.range, descriptor.complete_from_sequence);
        let (mut checkpoint, ahead) = if hourly || self.requires_packed_links() {
            (None, None)
        } else {
            self.restore_with_reads(root, selected, db, clusters)?
        };
        let expected = reader
            .manifest
            .review_counts
            .get(&format!("thread:{}", self.thread))
            .map_or(0, |c| c.operations);
        // Probe immutable prefix aliases while extending the checkpoint.
        // The entire result remains tentative
        // until every selected proof page and tail has been verified.
        let missing = checkpoint
            .as_mut()
            .map(|saved| std::mem::take(&mut saved.aliases))
            .unwrap_or_default();
        let reduce = || {
            let mut planned = checkpoint.as_ref().map_or(0, |saved| saved.covered);
            let ready = if let Some(reads) = ahead
                && let Some(saved) = checkpoint.take()
            {
                let result = profile.stage("packed_operations", || {
                    saved.extend(self, root, selected, reads.operations)
                })?;
                // A late operation can still invalidate a checked payload.
                // Drop both speculative buffers and pins before a full scan.
                if result.is_none() {
                    planned = 0;
                }
                result.map(|scan| match reads.measurements {
                    Some(prepared) => (scan, Some(prepared.blocks), prepared.rows),
                    None => (scan, None, None),
                })
            } else {
                None
            };
            let prepare = || {
                profile.stage("packed_operations", || {
                    if let Some(checkpoint) = checkpoint
                        && let Some(reduction) =
                            checkpoint.extend(self, root, selected, OperationReads::default())?
                    {
                        return Ok(reduction);
                    }
                    Ok((
                        self.scan(root, db, Some(selected), expected)?,
                        Totals::default(),
                        0,
                    ))
                })
            };
            let (files, skip) = self.uncovered(clusters, planned);
            // A direct chat can fetch its measurement suffix while extending
            // the checkpoint. Keep full single-chat scans streaming.
            let members = self.filter.thread_ids.as_ref();
            let tree = members.is_some_and(|ids| ids.len() > 1);
            let ((scan, mut totals, covered), mut blocks, mut buffered) = if let Some(ready) = ready
            {
                ready
            } else {
                let blocks = selected.blocks(root, self.thread, files);
                if blocks.is_none() && !files.is_empty() {
                    return Ok(None);
                }
                let (scan, buffered) = if let Some(blocks) = &blocks
                    && (tree || planned != 0)
                {
                    crate::read_cancel::parallel(db, prepare, |_| {
                        crate::report::ReportProfile::preparation().stage(
                            if tree {
                                "tree_measurement_read"
                            } else {
                                "chat_measurement_read"
                            },
                            || {
                                blocks.read_ahead(
                                    members,
                                    skip,
                                    READ_AHEAD_BYTES,
                                    crate::read_cancel::scoped_check(),
                                )
                            },
                        )
                    })?
                } else {
                    (prepare()?, None)
                };
                (scan, blocks, buffered)
            };
            let (remaining, skip) = self.uncovered(clusters, covered);
            if planned != covered {
                // A late operation invalidated the prefix. All the original
                // measurements, including its previously skipped rows, apply.
                buffered = None;
                blocks = selected.blocks(root, self.thread, remaining);
                if blocks.is_none() && !remaining.is_empty() {
                    return Ok(None);
                }
            }
            // The interval union no longer needs the operation dictionary. Sort
            // and merge it while the primary thread uses that index to resolve
            // measurements. An exact work lookup never repeats this union.
            let Scan {
                mut operations,
                intervals,
                retry_links,
                detail_count,
            } = scan;
            let mut fresh = Some(fresh);
            let mut append = None;
            let mut measure = |operations: &mut Operations, totals: &mut Totals| {
                if hourly {
                    totals.hours = Some(Default::default());
                }
                let mut visit = |thread: &str, row: packed_metrics::BorrowedMetric<'_>| {
                    if self.range.contains_millis(row.observed_at_ms) {
                        if row
                            .operation_id
                            .is_some_and(|id| self.omitted_operations.contains(id))
                            || row
                                .response_id
                                .is_some_and(|id| self.omitted_responses.contains(id))
                        {
                            return Err(crate::review_state::invalid("late journal work link"));
                        }
                        totals.observe(operations, thread, row)?;
                    }
                    Ok(())
                };
                if let Some(blocks) = &blocks {
                    blocks.visit_prepared(
                        self.filter.thread_ids.as_ref(),
                        skip,
                        buffered.take(),
                        |thread, block| {
                            packed_metrics::decode(block, &mut |row| visit(thread, row))
                        },
                    )?;
                }
                profile.stage("measurement_partitions", || {
                    if let Some(fresh) = fresh.take() {
                        append = fresh(tail)?;
                    }
                    if let Some(rows) = &append {
                        packed_metrics::fresh_append(db, rows, &mut visit)?;
                    }
                    Ok(())
                })
            };
            let ((), intervals) = crate::read_cancel::parallel(
                db,
                || {
                    profile.stage("packed_measurements", || {
                        measure(&mut operations, &mut totals)
                    })
                },
                |_| intervals.finish(),
            )?;
            // A checkpoint omits individual token links. Only a complete
            // scan can revisit every measurement affected by a late response.
            let late_operations = if covered == 0 {
                let Some(rows) = operations.resolve_late(
                    |mut ids| {
                        let Some(filter) = selected.operation_filter(root, descriptor) else {
                            return Ok(None);
                        };
                        let Some(partitions) = filter.candidate_partitions(&mut ids) else {
                            return Ok(None);
                        };
                        if ids.is_empty() {
                            return Ok(Some(Vec::new()));
                        }
                        let rows = profile.stage("packed_work_lookup", || {
                            super::work_lookup::packed(root, descriptor, db, ids, &partitions)
                        })?;
                        Ok(rows.filter(|rows| {
                            rows.iter().all(|row| {
                                !links::in_window(row, self.range)
                                    && !self.excluded.contains(&row.first_sequence)
                            })
                        }))
                    },
                    |operations| {
                        totals = Totals::default();
                        profile.stage("packed_work_measurements", || {
                            measure(operations, &mut totals)
                        })
                    },
                )?
                else {
                    return Ok(None);
                };
                rows
            } else {
                Vec::new()
            };
            Ok(Some(Measured {
                operations,
                late_operations,
                intervals,
                retry_links,
                detail_count,
                totals,
                covered,
            }))
        };
        let checking = !missing.is_empty();
        let (measured, proof) = if checking {
            crate::read_cancel::parallel(db, reduce, |_| {
                Ok(selected.checkpoint_filter(root, descriptor, self.thread, missing))
            })?
        } else {
            (reduce()?, None)
        };
        let Some(Measured {
            operations,
            late_operations,
            intervals,
            retry_links,
            detail_count,
            totals,
            covered,
        }) = measured
        else {
            return Ok(None);
        };
        if checking && covered != 0 && proof.is_none() {
            return Ok(None);
        }
        let Some((model_without_total, groups)) = profile.stage("packed_statistics", || {
            operations.finish_tokens(|ids| {
                if let Some(proof) = proof {
                    proof.retain_candidates(ids);
                    Ok(!ids.is_empty())
                } else {
                    needs_lookup(root, selected, descriptor, ids)
                }
            })
        })?
        else {
            return Ok(None);
        };
        let facets = profile.stage("packed_costs", || totals.finish(groups))?;
        Ok(Some(Evidence {
            #[cfg(test)]
            reused_measurements: covered,
            intervals,
            retry_links,
            detail_count,
            model_without_total,
            facets: Some(facets),
            late_operations,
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
            #[cfg(test)]
            reused_measurements: 0,
            model_without_total,
            facets: None,
            late_operations: Vec::new(),
            intervals,
            retry_links: self.retry_links,
            detail_count: self.detail_count,
        }))
    }
}
