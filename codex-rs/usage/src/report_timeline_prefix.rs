//! Exact, resumable reductions of whole immutable chat blocks. Only the
//! original inputs authorize reuse. A change to a previously counted row,
//! its classification or its token links restarts the reduction from scratch.
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::path::Path;
use std::time::Instant;

use duckdb::Connection;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use super::BorrowedOperation;
use super::GroupCache;
use super::IntervalAccumulator;
use super::OperationReads;
use super::Operations;
use super::PrefixReads;
use super::Prepared;
use super::READ_AHEAD_BYTES;
use super::Scan;
use super::Selection;
use super::Timeline;
use super::Totals;
use super::packed_metrics;
use super::packed_operations;
use super::timeline_scan;
use crate::Result;
use crate::TimeRange;
use crate::duckdb_connection::ReadBudget;
use crate::read_cancel::check;
use crate::reader_query::query_error;
use crate::report::ReportProfile;
use crate::report_batches::Inputs;
use crate::report_metrics::IntervalGroup;
use crate::report_query::checkpoint;
use crate::report_query::latest_classifications;
use crate::report_query::sql_columns;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_state::invalid;
use crate::review_storage::CLASSIFICATION_COLUMNS;

type RetryKey = (bool, Option<i64>, String);

pub(super) struct Rollup {
    operations: Operations,
    intervals: IntervalAccumulator<'static>,
    retries: BTreeMap<RetryKey, Value>,
    detail_count: u64,
}

pub(super) struct Reduction {
    rollup: Rollup,
    totals: Totals,
    timelines: usize,
    pub(super) covered: usize,
    pub(super) aliases: Vec<u64>,
}

impl Reduction {
    pub(super) fn extend(
        mut self,
        timeline: &Timeline<'_>,
        root: &Path,
        selected: &Selection,
        prepared: OperationReads<'_>,
    ) -> Result<Option<(Scan, Totals, usize)>> {
        // Add all newer operations before resolving any newer metrics.
        // Old measurements may refer to a now changed/missing operation or
        // an ambiguous response. In that case redo both scans in full.
        ReportProfile::preparation().stage("prefix_extend", || {
            timeline.extend(
                root,
                Some(selected),
                self.timelines,
                &mut self.rollup,
                prepared,
            )
        })?;
        if self.rollup.operations.prefix_invalid() {
            return Ok(None);
        }
        Ok(Some((self.rollup.into_scan(), self.totals, self.covered)))
    }
}

impl Rollup {
    pub(super) fn new(operations: Operations, range: TimeRange) -> Self {
        Self {
            operations,
            intervals: IntervalAccumulator::new(range, /*cancellation*/ None),
            retries: BTreeMap::new(),
            detail_count: 0,
        }
    }

    pub(super) fn observe(
        &mut self,
        row: &BorrowedOperation<'_>,
        group: &mut GroupCache<Option<IntervalGroup>>,
    ) -> Result<()> {
        self.operations.observe(row, group, |op, timing| {
            if op.kind != "wait" {
                self.detail_count += 1;
                if op.retry_of_operation_id.is_some() || op.rework_of_operation_id.is_some() {
                    // Same LIMIT and ascending NULLS LAST order as RetryEvidence.
                    let key = (op.started_at_ms.is_none(), op.started_at_ms, op.operation_id.to_owned());
                    self.retries.insert(key, json!({
                        "operationId": op.operation_id, "startedAtMs": op.started_at_ms,
                        "attemptNumber": op.attempt_number, "retryOfOperationId": op.retry_of_operation_id,
                        "reworkOfOperationId": op.rework_of_operation_id,
                    }));
                    if self.retries.len() > 17 {
                        self.retries.pop_last();
                    }
                }
            }
            self.intervals.observe_grouped(op.interval(), timing)
        })
    }

    pub(super) fn into_scan(self) -> Scan {
        Scan {
            operations: self.operations,
            intervals: self.intervals,
            retry_links: self.retries.into_values().collect(),
            detail_count: self.detail_count,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Bounds {
    first: i64,
    last: i64,
    last_sequence: u64,
}

impl Bounds {
    fn include(&mut self, time: i64) {
        self.first = self.first.min(time);
        self.last = self.last.max(time);
    }

    fn accepts(&self, range: TimeRange, excluded: &HashSet<u64>) -> bool {
        // Strict on both sides: an end equal to the lower bound is not
        // normally included. Unknown bounds were counted as unknown.
        (range.start_ms() == i64::MIN || range.start_ms() < self.first)
            && range.end_ms() > self.last
            && excluded
                .iter()
                .all(|sequence| *sequence > self.last_sequence)
    }
}

fn checkpoint_database(
    root: &Path,
    descriptor: &ReviewProjectionDescriptor,
) -> Result<(crate::read_cancel::Registration, Connection)> {
    let db =
        crate::duckdb_connection::open_read_in_memory(ReadBudget::Report).map_err(query_error)?;
    let registration = crate::read_cancel::register(&db)?;
    let inputs = Inputs {
        root,
        connection: &db,
        cancellation: None,
    };
    let source = inputs.source(
        "classification_versions",
        &descriptor.classification_files,
        &sql_columns(CLASSIFICATION_COLUMNS),
    )?;
    let classifications = latest_classifications(&source);
    db.execute_batch(&format!(
        "CREATE TEMP TABLE selected_classifications AS {classifications}"
    ))
    .map_err(query_error)?;
    Ok((registration, db))
}

pub(crate) struct BuiltPrefix {
    pub(crate) bytes: Vec<u8>,
    pub(crate) aliases: Vec<u64>,
}

/// Reuse the ordinary decoder on an already authenticated retained payload.
/// A read must independently repeat these checks on its own pinned inputs.
pub(crate) fn checkpoint_aliases(
    root: &Path,
    descriptor: &ReviewProjectionDescriptor,
    thread: &str,
    bytes: &[u8],
) -> Result<Option<Vec<u64>>> {
    let (_registration, db) = checkpoint_database(root, descriptor)?;
    Ok(
        decode_prefix(&db, thread, TimeRange::all(), &HashSet::new(), bytes)?
            .map(|(mut rollup, _)| rollup.operations.take_prefix_aliases()),
    )
}

/// Called by the bounded maintenance worker. No part of a failed
/// checkpoint is published, even when the deadline falls between sections.
#[expect(clippy::too_many_arguments)]
pub(crate) fn build_chat_prefix(
    root: &Path,
    selected: &Selection,
    descriptor: &ReviewProjectionDescriptor,
    thread: &str,
    timelines: &[String],
    measurements: &[String],
    expected: u64,
    deadline: Instant,
) -> Result<Option<BuiltPrefix>> {
    let budget = || {
        check()?;
        if Instant::now() >= deadline {
            return Err(invalid("review checkpoint budget exhausted"));
        }
        Ok(())
    };
    budget()?;
    let Some(operations) = selected.blocks(root, thread, timelines) else {
        return Ok(None);
    };
    let Some(metrics) = selected.blocks(root, thread, measurements) else {
        return Ok(None);
    };
    let (_registration, db) = checkpoint_database(root, descriptor)?;
    let range = TimeRange::all();
    let mut rollup = Rollup::new(Operations::for_prefix(&db, range, expected)?, range);
    let mut bounds = Bounds {
        first: i64::MAX,
        last: i64::MIN,
        last_sequence: 0,
    };
    let excluded = HashSet::new();
    operations.visit(|block| {
        budget()?;
        packed_operations::decode(
            block,
            thread,
            &excluded,
            range,
            &mut |sequence, row, group| {
                bounds.last_sequence = bounds.last_sequence.max(sequence);
                for time in [row.started_at_ms, row.ended_at_ms].into_iter().flatten() {
                    bounds.include(time);
                }
                rollup.observe(row, group)
            },
        )
    })?;
    if rollup.operations.prefix_invalid() || bounds.last_sequence == 0 {
        return Ok(None);
    }
    let mut totals = Totals::default();
    metrics.visit(|block| {
        budget()?;
        packed_metrics::decode(block, &mut |row| {
            bounds.include(row.observed_at_ms);
            rollup.operations.track_metric(&row)?;
            totals.observe(&mut rollup.operations, thread, row)
        })
    })?;
    if rollup.operations.prefix_invalid() || bounds.last == i64::MAX {
        return Ok(None);
    }
    budget()?;
    let mut out = Vec::new();
    let retries = rollup.retries.into_iter().collect::<Vec<_>>();
    checkpoint::put_json(&mut out, &(bounds, rollup.detail_count, retries))?;
    rollup.operations.save_prefix(&mut out)?;
    budget()?;
    rollup.intervals.save_prefix(&mut out)?;
    budget()?;
    totals.save_prefix(&mut out)?;
    budget()?;
    Ok(Some(BuiltPrefix {
        bytes: out,
        aliases: rollup.operations.take_prefix_aliases(),
    }))
}

impl Timeline<'_> {
    /// Fetch uncovered files while checking the saved thread. Only trees
    /// need the other threads in covered files. Until restore succeeds the
    /// skip counts authorize no omissions.
    pub(super) fn restore_with_reads<'a>(
        &'a self,
        root: &'a Path,
        selected: &'a Selection,
        db: &Connection,
        measurements: &[String],
    ) -> Result<(Option<Reduction>, Option<PrefixReads<'a>>)> {
        check()?;
        let restore = || {
            ReportProfile::preparation().stage("chat_prefix", || {
                self.restore(root, selected, db, measurements)
            })
        };
        let Some((ops, metrics)) = selected.prefix_hint(self.thread, &self.timelines, measurements)
        else {
            return Ok((None, None));
        };
        let (op_files, op_skip) = self.uncovered(&self.timelines, ops);
        let (metric_files, metric_skip) = self.uncovered(measurements, metrics);
        let fresh = &self.files[self.timelines.len()..];
        if op_files.is_empty() && metric_files.is_empty() && fresh.is_empty() {
            return Ok((restore()?, None));
        }
        let members = self.filter.thread_ids.as_ref();
        let tree = members.is_some_and(|ids| ids.len() > 1);
        let read = |files: &[String], skip, stage, budget| -> Result<Option<Prepared<'a>>> {
            let Some(blocks) = selected.blocks(root, self.thread, files) else {
                return Ok(None);
            };
            let rows = ReportProfile::preparation().stage(stage, || {
                blocks.read_ahead(members, skip, budget, crate::read_cancel::scoped_check())
            })?;
            Ok(Some(Prepared { blocks, rows }))
        };
        let operations = || {
            // Share the existing operation budget between packed blocks
            // and the small suffix of recently replaced Parquet files.
            let budget = if fresh.is_empty() {
                0
            } else {
                READ_AHEAD_BYTES / 8
            };
            let packed = read(
                op_files,
                op_skip,
                if tree {
                    "tree_operation_read"
                } else {
                    "chat_operation_read"
                },
                READ_AHEAD_BYTES - budget,
            )?;
            let partitions =
                ReportProfile::preparation().stage("operation_partition_read", || {
                    timeline_scan::Partitions::prepare(
                        root,
                        fresh,
                        self.filter,
                        &self.excluded,
                        self.range,
                        budget,
                    )
                })?;
            Ok(OperationReads { packed, partitions })
        };
        let metrics_ahead = || {
            read(
                metric_files,
                metric_skip,
                if tree {
                    "tree_measurement_read"
                } else {
                    "chat_measurement_read"
                },
                READ_AHEAD_BYTES,
            )
        };
        let (checkpoint, (operations, measurements)) =
            crate::read_cancel::parallel_read(restore, || {
                if op_files.is_empty() && fresh.is_empty() {
                    Ok((OperationReads::default(), metrics_ahead()?))
                } else if metric_files.is_empty() {
                    Ok((operations()?, None))
                } else {
                    crate::read_cancel::parallel_read(operations, metrics_ahead)
                }
            })?;
        let prepared = if checkpoint
            .as_ref()
            .is_some_and(|saved| saved.timelines == ops && saved.covered == metrics)
            && (op_files.is_empty() || operations.packed.is_some())
            && (metric_files.is_empty() || measurements.is_some())
        {
            Some(PrefixReads {
                operations,
                measurements,
            })
        } else {
            None
        };
        Ok((checkpoint, prepared))
    }

    fn restore(
        &self,
        root: &Path,
        selected: &Selection,
        db: &Connection,
        measurements: &[String],
    ) -> Result<Option<Reduction>> {
        let Some((timelines, covered, bytes)) =
            selected.chat_prefix(root, self.thread, &self.timelines, measurements)
        else {
            return Ok(None);
        };
        let profile = ReportProfile::preparation();
        let restored = profile.stage("prefix_decode", || {
            decode_prefix(db, self.thread, self.range, &self.excluded, &bytes)
        });
        drop(bytes);
        let Ok(Some((mut rollup, totals))) = restored else {
            check()?;
            return Ok(None);
        };
        Ok(Some(Reduction {
            aliases: rollup.operations.take_prefix_aliases(),
            rollup,
            totals,
            timelines,
            covered,
        }))
    }
}

fn decode_prefix(
    db: &Connection,
    thread: &str,
    range: TimeRange,
    excluded: &HashSet<u64>,
    mut input: &[u8],
) -> Result<Option<(Rollup, Totals)>> {
    let (bounds, detail_count, retries): (Bounds, u64, Vec<(RetryKey, Value)>) =
        checkpoint::take_json(&mut input)?;
    if retries.len() > 17 || !bounds.accepts(range, excluded) {
        return Ok(None);
    }
    let (operations, (intervals, totals)) =
        Operations::restore_prefix(db, range, &mut input, |tail| {
            ReportProfile::preparation().stage("prefix_intervals_and_totals", || {
                let intervals = IntervalAccumulator::restore_prefix(range, tail)?;
                let totals = Totals::restore_prefix(tail, thread)?;
                Ok((intervals, totals))
            })
        })?;
    if !input.is_empty() {
        return Err(invalid("trailing data in review checkpoint"));
    }
    let rollup = Rollup {
        operations,
        intervals,
        retries: retries.into_iter().collect(),
        detail_count,
    };
    Ok(Some((rollup, totals)))
}
