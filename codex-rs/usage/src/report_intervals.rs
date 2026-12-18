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
use groups::Dictionary;
use groups::Groups;
use groups::IntervalReport;
use groups::Membership;

// One numeric span per positive-length operation, independent of how many
// groups it belongs to. Reject excess input instead of publishing a prefix.
const MAX_SPANS: usize = 512 * 1024 * 1024 / size_of::<Span>();
const MAX_OWNER_ENDS: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy)]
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

pub(crate) fn interval_metrics(
    connection: &Connection,
    operations: &str,
    range: TimeRange,
    cancellation: Option<&GlobalReviewCancellation>,
) -> Result<IntervalReport> {
    let check_stage = || {
        crate::read_cancel::check()?;
        cancellation.map_or(Ok(()), GlobalReviewCancellation::check_stage)
    };
    let check = || {
        crate::read_cancel::check()?;
        cancellation.map_or(Ok(()), GlobalReviewCancellation::check)
    };
    check_stage()?;
    // Arrow cannot distinguish a failed fetch from EOF. Count input rows,
    // including unknown and retired intervals, on the same immutable slice.
    let expected: usize = connection
        .query_row(&format!("SELECT count(*) FROM ({operations})"), [], |row| {
            row.get(0)
        })
        .map_err(query_error)?;
    check_stage()?;
    let mut groups = Groups::new();
    let mut owners = Dictionary::default();
    let mut spans = Vec::new();
    spans
        .try_reserve_exact(expected.min(MAX_SPANS))
        .map_err(|_| invalid("cannot allocate review interval spans"))?;
    let mut consumed = 0_usize;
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
            check()?;
            consumed += batch.num_rows();
            if consumed > expected {
                return Err(invalid("unexpected review interval rows"));
            }
            observe(&batch, range, &mut groups, &mut owners, &mut spans)?;
        }
    }
    check_stage()?;
    if consumed != expected {
        return Err(invalid("incomplete review interval stream"));
    }
    let owner_count = owners.len();
    drop(owners);
    // One start order suffices for every subset, including each agent's
    // subset. Equal starts contribute the same union in any end order.
    spans.sort_unstable_by_key(|span| span.start);
    merge(&mut groups.metrics, &spans, owner_count, check)?;
    drop(spans);
    check_stage()?;
    groups.finish()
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

fn observe(
    batch: &RecordBatch,
    range: TimeRange,
    groups: &mut Groups,
    owners: &mut Dictionary,
    spans: &mut Vec<Span>,
) -> Result<()> {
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
    // Neighboring operations often have identical dimensions. Compare the
    // actual borrowed values; never use a hash alone as an identity.
    let mut previous = None;
    let mut previous_owner = None;
    for i in 0..batch.num_rows() {
        let work = [text(projects, i), text(streams, i), text(outcomes, i)];
        let phase = text(phases, i).unwrap_or("unknown");
        let activity = text(activities, i).unwrap_or("unknown");
        let key = (work, phase, activity);
        let membership = if let Some((prior, membership)) = previous
            && prior == key
        {
            membership
        } else {
            let membership = groups.resolve(work, phase, activity)?;
            previous = Some((key, membership));
            membership
        };
        let kind = text(kinds, i).unwrap_or("unknown");
        let wait = kind == "wait";
        let weight = weights.value(i);
        let mut reason = if retired.value(i) {
            Some("retired_interval")
        } else if starts.is_null(i) {
            Some("missing_start")
        } else if ends.is_null(i) {
            Some("missing_end")
        } else if ends.value(i) < starts.value(i) {
            Some("invalid_interval")
        } else {
            None
        };
        let endpoints = reason.is_none().then(|| (starts.value(i), ends.value(i)));
        if let Some((start, end)) = endpoints {
            let start = start.max(range.start_ms());
            let end = end.min(range.end_ms());
            if start < end {
                let owner = if wait {
                    Owner::Wait
                } else if let Some(agent) = text(agents, i) {
                    if let Some((prior, owner)) = previous_owner
                        && prior == agent
                    {
                        owner
                    } else {
                        let owner = Owner::Agent(owners.id(agent)?);
                        previous_owner = Some((agent, owner));
                        owner
                    }
                } else {
                    // Its elapsed contribution is known, but a missing owner
                    // leaves both execution measurements without exact coverage.
                    reason = Some("missing_active_owner");
                    Owner::Missing
                };
                if spans.len() == MAX_SPANS {
                    return Err(invalid("review interval spans exceed their capacity"));
                }
                spans.push(Span {
                    start,
                    end,
                    owner,
                    membership,
                });
            }
        }
        let unknown = reason.map(|reason| format!("{kind}:{reason}"));
        for group in membership.indices() {
            let metrics = &mut groups.metrics[group];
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
            if let Some(reason) = &unknown {
                *metrics.unknown_reasons.entry(reason.clone()).or_default() += weight;
                if wait {
                    metrics.wait_unknown += weight;
                } else {
                    metrics.active_unknown += weight;
                    metrics.elapsed_unknown += weight;
                }
            }
        }
    }
    Ok(())
}

fn merge(
    metrics: &mut [IntervalMetrics],
    spans: &[Span],
    owner_count: usize,
    check: impl Fn() -> Result<()>,
) -> Result<()> {
    let stride = metrics.len();
    let mut elapsed = vec![i64::MIN; stride];
    let mut waits = vec![i64::MIN; stride];
    // Compact dense indices keep common chat windows allocation-free in the
    // merge. For highly sparse sets, keep only observed agent/group pairs.
    let slots = stride.saturating_mul(owner_count);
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
