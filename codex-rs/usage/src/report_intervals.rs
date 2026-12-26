//! Merge every review timing set from one stream of selected operations.
use std::collections::HashMap;
use std::sync::Arc;

use duckdb::Connection;
use duckdb::arrow::array::Array;
use duckdb::arrow::array::BooleanArray;
use duckdb::arrow::array::Int64Array;
use duckdb::arrow::array::StringArray;
use duckdb::arrow::array::UInt64Array;
use duckdb::arrow::datatypes::DataType;
use duckdb::arrow::datatypes::Field;
use duckdb::arrow::datatypes::Schema;
use duckdb::arrow::record_batch::RecordBatch;

use super::IntervalMetrics;
use crate::Result;
use crate::TimeRange;
use crate::global_review_cancel::GlobalReviewCancellation;
use crate::review_state::invalid;
use crate::review_storage::query_error;

#[path = "report_intervals_groups.rs"]
mod groups;
#[path = "report_intervals_prefix.rs"]
mod prefix;
use groups::Dictionary;
use groups::Groups;
pub(crate) use groups::IntervalReport;
use groups::Label;
use groups::Membership;

// At most one span per positive-length operation, independent of how many
// groups it belongs to. Reject excess input instead of publishing a prefix.
const MAX_SPANS: usize = 512 * 1024 * 1024 / size_of::<Span>();
const MAX_OWNER_ENDS: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy, Eq, Hash, PartialEq, serde::Deserialize, serde::Serialize)]
enum Owner {
    Wait,
    Missing,
    Agent(u32),
}

#[derive(Clone, Copy)]
struct Span {
    start: i64,
    end: i64,
    owner: Owner,
    membership: Membership,
}

/// Durations already merged into every group. A later span may start
/// before this boundary even if its record sequence is strictly newer.
#[derive(Clone, Copy, Default, serde::Deserialize, serde::Serialize)]
struct Covered {
    count: usize,
    end: i64,
}

/// Reusable only for one immutable tuple of work, activity, kind and owner.
/// Resolve the owner lazily, since a clipped or unknown interval needs none.
pub(crate) struct IntervalGroup {
    membership: Membership,
    wait: bool,
    owner: Option<Owner>,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct Observations {
    membership: Membership,
    wait: bool,
    weight: u64,
    endpoints: Option<(i64, i64)>,
}

/// One operation or weighted retired observation. All labels can be borrowed
/// directly from a decoder. The owner is the agent ID, falling back to thread ID.
pub(crate) struct IntervalObservation<'a> {
    pub(crate) work: [Option<&'a str>; 3],
    pub(crate) phase: Option<&'a str>,
    pub(crate) activity: Option<&'a str>,
    pub(crate) kind: Option<&'a str>,
    pub(crate) owner: Option<&'a str>,
    pub(crate) start: Option<i64>,
    pub(crate) end: Option<i64>,
    pub(crate) weight: u64,
    pub(crate) retired: bool,
}

/// One bounded set of interval unions, independent of the source of the rows.
/// Only the cancellation handle must outlive a call to `observe_grouped`.
pub(crate) struct IntervalAccumulator<'a> {
    range: TimeRange,
    cancellation: Option<&'a GlobalReviewCancellation>,
    groups: Groups,
    owners: Dictionary,
    previous_owner: Option<Label>,
    spans: Vec<Span>,
    covered: Covered,
    pending: Option<Observations>,
    consumed: usize,
    unknown_key: String,
    remaining_reason_bytes: usize,
}

impl<'a> IntervalAccumulator<'a> {
    pub(crate) fn new(
        range: TimeRange,
        cancellation: Option<&'a GlobalReviewCancellation>,
    ) -> Self {
        Self {
            range,
            cancellation,
            groups: Groups::new(),
            owners: Dictionary::default(),
            previous_owner: None,
            spans: Vec::new(),
            covered: Covered::default(),
            pending: None,
            consumed: 0,
            unknown_key: String::new(),
            remaining_reason_bytes: groups::MAX_LABEL_BYTES,
        }
    }

    fn reserve(&mut self, additional: usize) -> Result<()> {
        self.spans
            .try_reserve_exact(additional.min(MAX_SPANS - self.spans.len()))
            .map_err(|_| invalid("cannot allocate review interval spans"))
    }

    pub(crate) fn observe_grouped(
        &mut self,
        row: IntervalObservation<'_>,
        group: &mut Option<IntervalGroup>,
    ) -> Result<()> {
        // Callback inputs need not have batch boundaries. Also sample on rows
        // without a span, including long runs of retired observations.
        if self.consumed.is_multiple_of(4096) {
            check(self.cancellation)?;
        }
        self.consumed = self
            .consumed
            .checked_add(1)
            .ok_or_else(|| invalid("review interval count overflow"))?;
        let kind = row.kind.unwrap_or("unknown");
        let group = match group {
            Some(group) => group,
            None => group.insert(IntervalGroup {
                membership: self.groups.resolve(
                    row.work,
                    row.phase.unwrap_or("unknown"),
                    row.activity.unwrap_or("unknown"),
                )?,
                wait: kind == "wait",
                owner: None,
            }),
        };
        let membership = group.membership;
        let wait = group.wait;
        let weight = row.weight;
        let (endpoints, mut reason) = match (row.retired, row.start, row.end) {
            (true, _, _) => (None, Some("retired_interval")),
            (false, None, _) => (None, Some("missing_start")),
            (false, _, None) => (None, Some("missing_end")),
            (false, Some(start), Some(end)) if end < start => (None, Some("invalid_interval")),
            (false, Some(start), Some(end)) => (Some((start, end)), None),
        };
        if let Some((start, end)) = endpoints {
            let start = start.max(self.range.start_ms());
            let end = end.min(self.range.end_ms());
            if start < end {
                let owner = if let Some(owner) = group.owner {
                    owner
                } else if wait {
                    Owner::Wait
                } else if let Some(agent) = row.owner {
                    if let Some(previous) = &self.previous_owner
                        && previous.name.as_ref() == agent
                    {
                        Owner::Agent(previous.id)
                    } else {
                        let label = self.owners.intern(agent)?;
                        let owner = Owner::Agent(label.id);
                        self.previous_owner = Some(label);
                        owner
                    }
                } else {
                    Owner::Missing
                };
                group.owner = Some(owner);
                if owner == Owner::Missing {
                    // Report every missing owner, even for coalesced spans.
                    reason = Some("missing_active_owner");
                }
                // A run can arrive out of time order. Only touching spans
                // with identical union targets can replace each other. Keep
                // the saved prefix immutable, even when a new row touches it.
                if self.spans.len() > self.covered.count
                    && let Some(last) = self.spans.last_mut()
                    && last.owner == owner
                    && last.membership == membership
                    && start <= last.end
                    && last.start <= end
                {
                    last.start = last.start.min(start);
                    last.end = last.end.max(end);
                } else {
                    if self.spans.len() == MAX_SPANS {
                        return Err(invalid("review interval spans exceed their capacity"));
                    }
                    if self.spans.len() == self.spans.capacity() {
                        self.reserve(self.spans.len().max(1024))?;
                    }
                    self.spans.push(Span {
                        start,
                        end,
                        owner,
                        membership,
                    });
                }
            }
        }
        let observations = Observations {
            membership,
            wait,
            weight,
            endpoints,
        };
        if let Some(reason) = reason {
            return self.count(observations, Some((kind, reason)));
        }
        // Union spans stay separate from the raw lifecycle bounds. Batch
        // known observations before updating all four or five memberships.
        if let Some(run) = &mut self.pending
            && run.membership == membership
            && run.wait == wait
            && let (Some((first, last)), Some((start, end))) = (&mut run.endpoints, endpoints)
        {
            run.weight = run
                .weight
                .checked_add(weight)
                .ok_or_else(|| invalid("review interval count overflow"))?;
            *first = (*first).min(start);
            *last = (*last).max(end);
            return Ok(());
        }
        if let Some(run) = self.pending.replace(observations) {
            self.count(run, /*unknown*/ None)?;
        }
        Ok(())
    }

    fn count(&mut self, observations: Observations, unknown: Option<(&str, &str)>) -> Result<()> {
        let Observations {
            membership,
            wait,
            weight,
            endpoints,
        } = observations;
        if let Some((kind, reason)) = unknown {
            // Kind comes from the reader. Bound both the reusable scratch
            // buffer and the copies retained across all groups.
            let bytes = kind.len().saturating_add(1 + reason.len());
            if bytes > groups::MAX_LABEL_BYTES {
                return Err(invalid("review interval reason exceeds its capacity"));
            }
            self.unknown_key.clear();
            self.unknown_key
                .try_reserve_exact(bytes)
                .map_err(|_| invalid("cannot allocate review interval reason"))?;
            self.unknown_key.push_str(kind);
            self.unknown_key.push(':');
            self.unknown_key.push_str(reason);
        }
        for group in membership.indices() {
            let metrics = &mut self.groups.metrics[group];
            metrics.operations = metrics
                .operations
                .checked_add(weight)
                .ok_or_else(|| invalid("review interval count overflow"))?;
            // All other counters are nonnegative subsets of operations.
            if wait {
                metrics.wait_observations += weight;
            } else {
                metrics.execution_observations += weight;
            }
            if let Some((start, end)) = endpoints {
                metrics.first_started_at_ms =
                    Some(metrics.first_started_at_ms.unwrap_or(start).min(start));
                metrics.last_ended_at_ms = Some(metrics.last_ended_at_ms.unwrap_or(end).max(end));
            }
            if unknown.is_some() {
                if let Some(count) = metrics.unknown_reasons.get_mut(&self.unknown_key) {
                    *count += weight;
                } else {
                    self.remaining_reason_bytes = self
                        .remaining_reason_bytes
                        .checked_sub(self.unknown_key.len())
                        .ok_or_else(|| invalid("review interval reasons exceed their capacity"))?;
                    metrics
                        .unknown_reasons
                        .insert(self.unknown_key.clone(), weight);
                }
                if wait {
                    metrics.wait_unknown += weight;
                } else {
                    metrics.active_unknown += weight;
                    metrics.elapsed_unknown += weight;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<IntervalReport> {
        if let Some(run) = self.pending.take() {
            self.count(run, /*unknown*/ None)?;
        }
        let Self {
            cancellation,
            mut groups,
            mut spans,
            covered,
            owners,
            ..
        } = self;
        check_stage(cancellation)?;
        let owner_count = owners.len();
        drop(owners);
        merge(
            &mut groups.metrics,
            &mut spans,
            covered,
            owner_count,
            || check(cancellation),
        )?;
        drop(spans);
        check_stage(cancellation)?;
        groups.finish()
    }
}

fn check_stage(cancellation: Option<&GlobalReviewCancellation>) -> Result<()> {
    crate::read_cancel::check()?;
    cancellation.map_or(Ok(()), GlobalReviewCancellation::check_stage)
}

fn check(cancellation: Option<&GlobalReviewCancellation>) -> Result<()> {
    crate::read_cancel::check()?;
    cancellation.map_or(Ok(()), GlobalReviewCancellation::check)
}

pub(crate) fn interval_metrics(
    connection: &Connection,
    operations: &str,
    range: TimeRange,
    cancellation: Option<&GlobalReviewCancellation>,
) -> Result<IntervalReport> {
    check_stage(cancellation)?;
    // Arrow cannot distinguish a failed fetch from EOF. Count input rows,
    // including unknown and retired intervals, on the same immutable slice.
    let expected: usize = connection
        .query_row(&format!("SELECT count(*) FROM ({operations})"), [], |row| {
            row.get(0)
        })
        .map_err(query_error)?;
    check_stage(cancellation)?;
    let mut accumulator = IntervalAccumulator::new(range, cancellation);
    accumulator.reserve(expected)?;
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("started_at_ms", DataType::Int64, /*nullable*/ true),
            Field::new("ended_at_ms", DataType::Int64, /*nullable*/ true),
            Field::new("kind", DataType::Utf8, /*nullable*/ true),
            Field::new("interval_owner", DataType::Utf8, /*nullable*/ true),
            Field::new("phase", DataType::Utf8, /*nullable*/ true),
            Field::new("activity", DataType::Utf8, /*nullable*/ true),
            Field::new("native_project_id", DataType::Utf8, /*nullable*/ true),
            Field::new("workstream_id", DataType::Utf8, /*nullable*/ true),
            Field::new("outcome_id", DataType::Utf8, /*nullable*/ true),
            Field::new(
                "observation_weight",
                DataType::UInt64,
                /*nullable*/ false,
            ),
            Field::new(
                "retired_interval",
                DataType::Boolean,
                /*nullable*/ false,
            ),
        ]));
        let mut statement = connection
            .prepare(&format!(
                "SELECT started_at_ms,ended_at_ms,kind,COALESCE(agent_id,thread_id) interval_owner,
                    phase,activity,native_project_id,workstream_id,outcome_id,
                    observation_weight::UBIGINT,retired_interval FROM ({operations})"
            ))
            .map_err(query_error)?;
        let stream = statement.stream_arrow([], schema).map_err(query_error)?;
        for batch in stream {
            check(cancellation)?;
            if batch.num_rows() > expected - accumulator.consumed {
                return Err(invalid("unexpected review interval rows"));
            }
            observe_batch(&batch, &mut accumulator)?;
        }
    }
    if accumulator.consumed != expected {
        check_stage(cancellation)?;
        return Err(invalid("incomplete review interval stream"));
    }
    accumulator.finish()
}

fn column<T: 'static>(batch: &RecordBatch, index: usize) -> Result<&T> {
    batch
        .column(index)
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| invalid("invalid review interval column"))
}

fn text(values: &StringArray, index: usize) -> Option<&str> {
    values.is_valid(index).then(|| values.value(index))
}

fn observe_batch(batch: &RecordBatch, accumulator: &mut IntervalAccumulator<'_>) -> Result<()> {
    let starts = column::<Int64Array>(batch, /*index*/ 0)?;
    let ends = column::<Int64Array>(batch, /*index*/ 1)?;
    let kinds = column::<StringArray>(batch, /*index*/ 2)?;
    let agents = column::<StringArray>(batch, /*index*/ 3)?;
    let phases = column::<StringArray>(batch, /*index*/ 4)?;
    let activities = column::<StringArray>(batch, /*index*/ 5)?;
    let projects = column::<StringArray>(batch, /*index*/ 6)?;
    let streams = column::<StringArray>(batch, /*index*/ 7)?;
    let outcomes = column::<StringArray>(batch, /*index*/ 8)?;
    let weights = column::<UInt64Array>(batch, /*index*/ 9)?;
    let retired = column::<BooleanArray>(batch, /*index*/ 10)?;
    for i in 0..batch.num_rows() {
        accumulator.observe_grouped(
            IntervalObservation {
                work: [text(projects, i), text(streams, i), text(outcomes, i)],
                phase: text(phases, i),
                activity: text(activities, i),
                kind: text(kinds, i),
                owner: text(agents, i),
                start: starts.is_valid(i).then(|| starts.value(i)),
                end: ends.is_valid(i).then(|| ends.value(i)),
                weight: weights.value(i),
                retired: retired.value(i),
            },
            /*group*/ &mut None,
        )?;
    }
    Ok(())
}

fn merge(
    metrics: &mut [IntervalMetrics],
    spans: &mut [Span],
    covered: Covered,
    owner_count: usize,
    check: impl Fn() -> Result<()>,
) -> Result<()> {
    if covered.count == spans.len() {
        return Ok(());
    }
    let stride = metrics.len();
    let slots = stride.saturating_mul(owner_count);
    // Disjoint time ranges have additive unions for every group and owner.
    // On overlap, replay the exact spans. Also replay sparse owner sets so
    // the capacity check still sees every distinct (owner, group) pair.
    let spans = if covered.count > 0
        && (slots > MAX_OWNER_ENDS
            || spans[covered.count..]
                .iter()
                .any(|span| span.start < covered.end))
    {
        for row in metrics.iter_mut() {
            (row.active_ms, row.elapsed_ms, row.wait_ms) = (0, 0, 0);
        }
        spans
    } else {
        &mut spans[covered.count..]
    };
    // One start order suffices for every subset, including each agent's
    // subset. Equal starts contribute the same union in any end order.
    spans.sort_unstable_by_key(|span| span.start);
    let mut elapsed = vec![i64::MIN; stride];
    let mut waits = vec![i64::MIN; stride];
    // Compact dense indices keep common chat windows allocation-free in the
    // merge. For highly sparse sets, keep only observed agent/group pairs.
    let mut active = if slots <= MAX_OWNER_ENDS {
        vec![i64::MIN; slots]
    } else {
        Vec::new()
    };
    let mut sparse = HashMap::new();
    for batch in spans.chunks(4096) {
        check()?;
        for span in batch {
            for group in span.membership.indices() {
                let row = &mut metrics[group];
                if matches!(span.owner, Owner::Wait) {
                    extend(&mut row.wait_ms, &mut waits[group], span)?;
                    continue;
                }
                extend(&mut row.elapsed_ms, &mut elapsed[group], span)?;
                if let Owner::Agent(owner) = span.owner {
                    let end = if active.is_empty() {
                        sparse.entry((owner, group as u16)).or_insert(i64::MIN)
                    } else {
                        &mut active[owner as usize * stride + group]
                    };
                    extend(&mut row.active_ms, end, span)?;
                }
            }
        }
        if sparse.len() > MAX_OWNER_ENDS {
            return Err(invalid("too many distinct review interval owners"));
        }
    }
    Ok(())
}

fn extend(duration: &mut u64, covered: &mut i64, span: &Span) -> Result<()> {
    let start = span.start.max(*covered);
    if span.end > start {
        *duration = duration
            .checked_add(span.end.abs_diff(start))
            .ok_or_else(|| invalid("timing duration overflow"))?;
        *covered = span.end;
    }
    Ok(())
}
