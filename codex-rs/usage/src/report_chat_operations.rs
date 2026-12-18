//! Fold a single complete chat while its operation batches are borrowed.
//! Keep explicit references to every operation, including tools and waits.
//! No in-memory prefix may stand in for the complete scoped SQL selection.
use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::BuildHasher;
use std::sync::Arc;

use duckdb::Connection;
use duckdb::arrow::array::Array;
use duckdb::arrow::array::BooleanArray;
use duckdb::arrow::array::Int64Array;
use duckdb::arrow::array::StringArray;
use duckdb::arrow::datatypes::DataType;
use duckdb::arrow::datatypes::Field;
use duckdb::arrow::datatypes::Schema;
use duckdb::arrow::record_batch::RecordBatch;

use super::timeline_scan::BorrowedOperation;
use crate::Result;
use crate::TimeRange;
use crate::read_cancel::check;
use crate::reader_query::query_error;
use crate::review_state::invalid;

#[path = "report_chat_tables.rs"]
mod tables;

// Bound both the number of hash entries and their variable-length payload.
// Larger chats fall back to the existing DuckDB plan.
const MAX_OPERATIONS: usize = 1 << 20;
const MAX_METRICS: usize = 1 << 19;
const MAX_GROUPS: usize = 1 << 16;
const MAX_BYTES: usize = 128 << 20;

struct Operation {
    group: u32,
    response: Option<u32>,
    model: bool,
    total: bool,
}

struct Response {
    // A collision removes attribution, but a total still covers *every*
    // model request with this response, even across conflicting references.
    unique: Option<(Box<str>, u32)>,
    total: bool,
}

struct Match {
    metric_id: i64,
    group: u32,
    provider_only: Option<u32>,
    conflict: bool,
}

struct Group {
    dimensions: [Option<Box<str>>; 11],
    counts: [u64; 8],
}

#[derive(Default)]
struct Statistics {
    buckets: HashMap<u64, Vec<u32>>,
    groups: Vec<Group>,
    recent: u32,
}

impl Statistics {
    fn group(&mut self, dimensions: [Option<&str>; 11], bytes: &mut usize) -> Option<u32> {
        let matches =
            |group: &Group| group.dimensions.each_ref().map(Option::as_deref) == dimensions;
        // Timeline spans are adjacent within a group. Avoid rehashing
        // the labels for each of those operations.
        if self.groups.get(self.recent as usize).is_some_and(matches) {
            return Some(self.recent);
        }
        let hash = self.buckets.hasher().hash_one(dimensions);
        let bucket = self.buckets.entry(hash).or_default();
        if let Some(&id) = bucket
            .iter()
            .find(|&&id| matches(&self.groups[id as usize]))
        {
            self.recent = id;
            return Some(id);
        }
        *bytes += dimensions
            .iter()
            .flatten()
            .map(|name| name.len())
            .sum::<usize>();
        if *bytes > MAX_BYTES || self.groups.len() >= MAX_GROUPS {
            return None;
        }
        self.recent = self.groups.len() as u32;
        self.groups.push(Group {
            dimensions: dimensions.map(|value| value.map(Box::from)),
            counts: [0; 8],
        });
        bucket.push(self.recent);
        Some(self.recent)
    }
}

pub(super) struct Operations {
    range: TimeRange,
    corrections: HashMap<String, [Option<String>; 3]>,
    statistics: Statistics,
    direct: HashMap<Box<str>, Operation>,
    response_ids: HashMap<Box<str>, u32>,
    responses: Vec<Response>,
    bytes: usize,
    fallback: bool,
}

impl Operations {
    pub(super) fn new(connection: &Connection, range: TimeRange) -> Result<Self> {
        check()?;
        let expected: usize = connection
            .query_row("SELECT count(*) FROM selected_classifications", [], |row| {
                row.get(0)
            })
            .map_err(query_error)?;
        let mut operations = Self {
            range,
            corrections: HashMap::new(),
            statistics: Statistics::default(),
            direct: HashMap::new(),
            response_ids: HashMap::new(),
            responses: Vec::new(),
            bytes: 0,
            fallback: expected > MAX_GROUPS,
        };
        if expected == 0 || operations.fallback {
            return Ok(operations);
        }
        let mut statement = connection
            .prepare(
                "SELECT operation_id,phase,activity,classification FROM selected_classifications",
            )
            .map_err(query_error)?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    [row.get::<_, Option<String>>(1)?, row.get(2)?, row.get(3)?],
                ))
            })
            .map_err(query_error)?;
        for (index, row) in rows.enumerate() {
            if index.is_multiple_of(1024) {
                check()?;
            }
            let (id, fields) = row.map_err(query_error)?;
            operations.bytes += id.len() + fields.iter().flatten().map(String::len).sum::<usize>();
            if operations.bytes > MAX_BYTES {
                operations.fallback = true;
                return Ok(operations);
            }
            operations.corrections.insert(id, fields);
        }
        if operations.corrections.len() != expected {
            return Err(invalid("incomplete chat classifications"));
        }
        Ok(operations)
    }

    /// Apply the latest override before both the interval observer and
    /// grouped statistics see the operation. Null fields retain their source.
    pub(super) fn observe(
        &mut self,
        row: BorrowedOperation<'_>,
        visit: impl FnOnce(&BorrowedOperation<'_>) -> Result<()>,
    ) -> Result<()> {
        if self.fallback {
            return Ok(());
        }
        let id = row.operation_id;
        let row = if let Some([phase, activity, classification]) = self.corrections.get(id) {
            BorrowedOperation {
                phase: phase.as_deref().or(row.phase),
                activity: activity.as_deref().or(row.activity),
                classification: classification.as_deref().or(row.classification),
                ..row
            }
        } else {
            row
        };
        self.bytes += id.len() + row.response_id.map_or(0, |key| key.len() + id.len());
        if self.direct.len() >= MAX_OPERATIONS || self.bytes > MAX_BYTES {
            self.fallback = true;
            return Ok(());
        }
        let dimensions = [
            row.thread_id,
            row.repository_id,
            row.tool,
            Some(row.kind),
            row.outcome,
            row.phase,
            row.activity,
            row.classification,
            row.work_native_project_id,
            row.workstream_id,
            row.work_outcome_id,
        ];
        let Some(group) = self.statistics.group(dimensions, &mut self.bytes) else {
            self.fallback = true;
            return Ok(());
        };
        let response = row.response_id.map(|key| {
            if let Some(&index) = self.response_ids.get(key) {
                self.responses[index as usize].unique = None;
                index
            } else {
                let index = self.responses.len() as u32;
                self.response_ids.insert(Box::from(key), index);
                self.responses.push(Response {
                    unique: Some((Box::from(id), group)),
                    total: false,
                });
                index
            }
        });
        let model = row.kind == "model_request";
        let operation = Operation {
            group,
            response,
            model,
            total: false,
        };
        if self.direct.insert(Box::from(id), operation).is_some() {
            self.fallback = true;
            return Ok(());
        }
        // Match detail_statistics, including waits and incomplete intervals.
        let counts = &mut self.statistics.groups[group as usize].counts;
        counts[0] += 1;
        if let (Some(start), Some(end)) = (row.started_at_ms, row.ended_at_ms) {
            let first = start.max(self.range.start_ms());
            let last = end.min(self.range.end_ms());
            let duration = last.max(first).abs_diff(first);
            counts[1] = counts[1]
                .checked_add(duration)
                .ok_or_else(|| invalid("chat operation duration overflow"))?;
        } else {
            counts[2] += 1;
        }
        let execution = row.kind != "wait";
        let retry = row.retry_of_operation_id.is_some();
        let rework = row.rework_of_operation_id.is_some();
        counts[3] += u64::from(!row.terminal_observed);
        counts[4] += u64::from(execution && rework);
        counts[5] += u64::from(model && retry);
        counts[6] += u64::from(model && row.attempt_number.is_some());
        counts[7] += u64::from(execution && (retry || rework));
        visit(&row)
    }

    fn link_batch(
        &mut self,
        batch: &RecordBatch,
        links: &mut Vec<Match>,
        missing: &mut HashSet<String>,
    ) -> Result<()> {
        let metrics = column::<Int64Array>(batch, /*index*/ 0)?;
        let operations = column::<StringArray>(batch, /*index*/ 1)?;
        let responses = column::<StringArray>(batch, /*index*/ 2)?;
        let totals = column::<BooleanArray>(batch, /*index*/ 3)?;
        let uncaptured = column::<BooleanArray>(batch, /*index*/ 4)?;
        if metrics.null_count() + totals.null_count() + uncaptured.null_count() != 0 {
            return Err(invalid("missing chat metric identity or coverage"));
        }
        for i in 0..batch.num_rows() {
            let id = operations.is_valid(i).then(|| operations.value(i));
            let direct = id.and_then(|value| self.direct.get_mut(value));
            if direct.is_none()
                && uncaptured.value(i)
                && let Some(id) = id
                && !missing.contains(id)
            {
                self.bytes += id.len();
                if self.bytes > MAX_BYTES {
                    self.fallback = true;
                    return Ok(());
                }
                missing.insert(id.to_owned());
            }
            let response = responses
                .is_valid(i)
                .then(|| responses.value(i))
                .and_then(|value| self.response_ids.get(value))
                .and_then(|&index| {
                    let entry = &mut self.responses[index as usize];
                    entry.total |= totals.value(i);
                    entry
                        .unique
                        .as_ref()
                        .map(|(key, group)| (index, *group, Some(key.as_ref()) != id))
                });
            let metric_id = metrics.value(i);
            if let Some(operation) = direct {
                operation.total |= totals.value(i);
                links.push(Match {
                    metric_id,
                    group: operation.group,
                    provider_only: None,
                    conflict: response.is_some_and(|(_, _, conflict)| conflict),
                });
            } else if let Some((index, group, _)) = response {
                links.push(Match {
                    metric_id,
                    group,
                    provider_only: Some(index),
                    conflict: false,
                });
            }
        }
        Ok(())
    }

    /// Run on the primary connection after pricing is complete. Resolve late
    /// references before producing either shared table. A late operation can
    /// change response uniqueness for unrelated metrics in the work scope.
    pub(super) fn finish(
        mut self,
        connection: &Connection,
        needs_lookup: impl FnOnce(&mut Vec<String>) -> Result<bool>,
    ) -> Result<Option<u64>> {
        check()?;
        if self.fallback {
            return Ok(None);
        }
        // DuckDB's Arrow iterator can terminate before EOF on a fetch error.
        // Count the same immutable view, including every unmatched metric.
        let expected: usize = connection
            .query_row(
                "SELECT count(*) FROM report_slice.token_metrics",
                [],
                |row| row.get(0),
            )
            .map_err(query_error)?;
        if expected > MAX_METRICS {
            return Ok(None);
        }
        let mut links = Vec::with_capacity(expected);
        let mut missing = HashSet::new();
        let mut consumed = 0;
        if expected != 0 {
            let schema = Arc::new(Schema::new(vec![
                Field::new("metric_id", DataType::Int64, /*nullable*/ false),
                Field::new("operation_id", DataType::Utf8, /*nullable*/ true),
                Field::new("response_id", DataType::Utf8, /*nullable*/ true),
                Field::new("has_total", DataType::Boolean, /*nullable*/ false),
                Field::new("uncaptured", DataType::Boolean, /*nullable*/ false),
            ]));
            let mut statement = connection
                .prepare(
                    "SELECT rowid::BIGINT metric_id,operation_id,response_id,
                            provider_total_tokens IS NOT NULL has_total,
                            work_native_project_id IS NULL uncaptured
                     FROM report_slice.token_metrics",
                )
                .map_err(query_error)?;
            for batch in statement.stream_arrow([], schema).map_err(query_error)? {
                check()?;
                consumed += batch.num_rows();
                if consumed > expected {
                    return Err(invalid("unexpected chat metric rows"));
                }
                self.link_batch(&batch, &mut links, &mut missing)?;
                if self.fallback {
                    return Ok(None);
                }
            }
        }
        check()?;
        if consumed != expected {
            return Err(invalid("incomplete chat metric stream"));
        }
        let uncovered = self
            .direct
            .values()
            .filter(|op| {
                op.model
                    && !op.total
                    && op
                        .response
                        .is_none_or(|id| !self.responses[id as usize].total)
            })
            .count() as u64;
        drop(self.direct);
        drop(self.response_ids);
        if !missing.is_empty() && needs_lookup(&mut missing.into_iter().collect())? {
            return Ok(None);
        }
        check()?;
        tables::write(connection, &self.statistics.groups, &self.responses, &links)?;
        let written: usize = connection
            .query_row("SELECT count(*) FROM report_slice.token_links", [], |row| {
                row.get(0)
            })
            .map_err(query_error)?;
        if written != expected {
            return Err(invalid("incomplete chat token links"));
        }
        Ok(Some(uncovered))
    }
}

fn column<T: 'static>(batch: &RecordBatch, index: usize) -> Result<&T> {
    batch
        .column(index)
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| invalid("invalid chat metric column"))
}
