//! Fold a single complete chat while its operation batches are borrowed.
//! Keep explicit references to every operation, including tools and waits.
//! A restored prefix must be completed from the same scoped selection.
use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::BuildHasher;

use duckdb::Connection;
use serde::Deserialize;
use serde::Serialize;

use super::packed_metrics::BorrowedMetric;
use super::timeline_scan::BorrowedOperation;
use crate::Result;
use crate::TimeRange;
use crate::read_cancel::check;
use crate::reader_query::query_error;
use crate::review_state::invalid;

#[path = "report_chat_ids.rs"]
mod ids;
use ids::Ids;
#[path = "report_chat_late.rs"]
mod late;
#[path = "report_chat_prefix.rs"]
mod prefix;
#[path = "report_chat_tables.rs"]
mod tables;

// Bound both the number of hash entries and their variable-length payload.
// Larger chats fall back to the existing DuckDB plan.
const MAX_OPERATIONS: usize = 1 << 20;
const MAX_METRICS: usize = 1 << 19;
const MAX_GROUPS: usize = 1 << 16;
const MAX_BYTES: usize = 128 << 20;

#[derive(Default)]
struct Operation {
    observed: bool,
    group: u32,
    response: Option<u32>,
    model: bool,
    total: bool,
    referenced: bool,
}

#[derive(Default)]
struct Response {
    // A collision removes attribution, but a total still covers *every*
    // model request with this response, even across conflicting references.
    unique: Option<u32>,
    total: bool,
    referenced: bool,
}

struct Reference<'a> {
    operation_id: Option<&'a str>,
    response_id: Option<&'a str>,
    total: bool,
    uncaptured: bool,
}

struct Resolved {
    operation: u32,
    provider_only: bool,
    conflict: bool,
}

pub(crate) struct TokenDimensions<'a> {
    pub(crate) phase: &'a str,
    pub(crate) activity: &'a str,
    pub(crate) classification: &'a str,
    pub(crate) work_native_project_id: Option<&'a str>,
    pub(crate) workstream_id: Option<&'a str>,
    pub(crate) work_outcome_id: Option<&'a str>,
}

struct Match {
    metric_id: i64,
    group: u32,
    provider_only: Option<u32>,
    conflict: bool,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
pub(super) struct Group {
    pub(super) dimensions: [Option<Box<str>>; 11],
    pub(super) counts: [u64; 8],
}

/// One immutable dimension tuple. Timing also distinguishes the agent, so
/// this belongs to the decoder's dictionary, not the statistics group.
#[derive(Default)]
pub(super) struct GroupCache<I> {
    statistics: Option<u32>,
    intervals: I,
}

#[derive(Default)]
struct Statistics {
    buckets: HashMap<u64, Vec<u32>>,
    groups: Vec<Group>,
    recent: u32,
}

impl Statistics {
    fn group<S: std::ops::Deref<Target = str> + Into<Box<str>>>(
        &mut self,
        labels: [Option<S>; 11],
        bytes: &mut usize,
    ) -> Option<u32> {
        // A restored group already owns each label. Fresh observations
        // continue to allocate only after a miss.
        let dimensions = labels.each_ref().map(Option::as_deref);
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
            dimensions: labels.map(|value| value.map(Into::into)),
            counts: [0; 8],
        });
        bucket.push(self.recent);
        Some(self.recent)
    }
}

pub(super) struct Operations {
    range: TimeRange,
    corrections: Vec<[Option<String>; 3]>,
    statistics: Statistics,
    operation_ids: Ids,
    direct: Vec<Operation>,
    observed: usize,
    response_ids: Ids,
    responses: Vec<Response>,
    // Append-only until link resolution drains it. The timeline can prove
    // absence for the initial set while the measurement suffix is read.
    missing: HashSet<String>,
    late: late::Links,
    metrics: usize,
    bytes: usize,
    fallback: bool,
    // Only prefix construction records metric references and the exact
    // ordered correction rows. Restored readers only probe the saved bits.
    prefix: Option<Vec<u8>>,
}

enum Corrections {
    Labels,
    WithSource,
}

impl Operations {
    pub(super) fn new(
        connection: &Connection,
        range: TimeRange,
        expected_operations: u64,
    ) -> Result<Self> {
        Self::with_corrections(connection, range, expected_operations, Corrections::Labels)
    }

    fn with_corrections(
        connection: &Connection,
        range: TimeRange,
        expected_operations: u64,
        corrections: Corrections,
    ) -> Result<Self> {
        check()?;
        let expected: usize = connection
            .query_row("SELECT count(*) FROM selected_classifications", [], |row| {
                row.get(0)
            })
            .map_err(query_error)?;
        let capacity = expected_operations.min(MAX_OPERATIONS as u64) as usize;
        let overrides = expected.min(MAX_GROUPS);
        let mut operations = Self {
            range,
            corrections: Vec::with_capacity(overrides),
            statistics: Statistics::default(),
            operation_ids: Ids::new(capacity + overrides),
            direct: Vec::with_capacity(capacity + overrides),
            observed: 0,
            response_ids: Ids::new(capacity / 8),
            responses: Vec::with_capacity(capacity / 8),
            missing: HashSet::new(),
            late: late::Links::default(),
            metrics: 0,
            bytes: 0,
            fallback: expected > MAX_GROUPS,
            prefix: matches!(corrections, Corrections::WithSource).then(Vec::new),
        };
        if expected == 0 || operations.fallback {
            return Ok(operations);
        }
        // Derive the labels and their full source evidence from one ordered
        // scan. An otherwise identical correction can have a new sequence.
        let query = match corrections {
            Corrections::Labels => {
                "SELECT operation_id,phase,activity,classification
                FROM selected_classifications ORDER BY operation_id"
            }
            Corrections::WithSource => {
                "SELECT operation_id,phase,activity,classification,to_json(c)::VARCHAR
                FROM selected_classifications c ORDER BY c.operation_id"
            }
        };
        let mut statement = connection.prepare(query).map_err(query_error)?;
        let mut rows = statement.query([]).map_err(query_error)?;
        while let Some(row) = rows.next().map_err(query_error)? {
            let index = operations.corrections.len();
            if index.is_multiple_of(1024) {
                check()?;
            }
            if index >= expected {
                return Err(invalid("unexpected chat classifications"));
            }
            let id = row.get::<_, String>(0).map_err(query_error)?;
            let fields: [Option<String>; 3] = [
                row.get(1).map_err(query_error)?,
                row.get(2).map_err(query_error)?,
                row.get(3).map_err(query_error)?,
            ];
            if let Some(prefix) = &mut operations.prefix {
                let source = row.get::<_, String>(4).map_err(query_error)?;
                super::checkpoint::put(prefix, source.as_bytes())?;
            }
            operations.bytes += id.len() + fields.iter().flatten().map(String::len).sum::<usize>();
            if operations.bytes > MAX_BYTES {
                operations.fallback = true;
                return Ok(operations);
            }
            // Reserve the first IDs for overrides. This saves an independent
            // string lookup on every operation. A correction alone is never
            // evidence that an operation was selected in the current window.
            if operations.operation_ids.intern(&id)? as usize != index {
                return Err(invalid("duplicate chat classification"));
            }
            operations.corrections.push(fields);
            operations.direct.push(Operation::default());
        }
        if operations.corrections.len() != expected {
            return Err(invalid("incomplete chat classifications"));
        }
        Ok(operations)
    }

    /// Apply the latest override before both the interval observer and
    /// grouped statistics see the operation. Null fields retain their source.
    pub(super) fn observe<I: Default>(
        &mut self,
        row: &BorrowedOperation<'_>,
        cache: &mut GroupCache<I>,
        visit: impl FnOnce(&BorrowedOperation<'_>, &mut I) -> Result<()>,
    ) -> Result<()> {
        if self.fallback {
            return Ok(());
        }
        let id = row.operation_id;
        self.bytes += id.len() + row.response_id.map_or(0, str::len);
        if self.observed >= MAX_OPERATIONS || self.bytes > MAX_BYTES {
            self.fallback = true;
            return Ok(());
        }
        let operation = self.operation_ids.intern(id)?;
        let index = operation as usize;
        if self
            .direct
            .get(index)
            .is_some_and(|op| op.observed || op.referenced)
        {
            self.fallback = true;
            return Ok(());
        }
        let corrected;
        let mut scratch;
        let (row, cache) =
            if let Some([phase, activity, classification]) = self.corrections.get(index) {
                // This override belongs only to the named operation. Never read
                // or replace the dictionary entry with an overridden mapping.
                corrected = BorrowedOperation {
                    phase: phase.as_deref().or(row.phase),
                    activity: activity.as_deref().or(row.activity),
                    classification: classification.as_deref().or(row.classification),
                    ..*row
                };
                scratch = GroupCache::default();
                (&corrected, &mut scratch)
            } else {
                (row, cache)
            };
        let group = if let Some(group) = cache.statistics {
            group
        } else {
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
            cache.statistics = Some(group);
            group
        };
        let response = if let Some(key) = row.response_id {
            let index = self.response_ids.intern(key)?;
            if let Some(response) = self.responses.get_mut(index as usize) {
                if response.referenced {
                    self.fallback = true;
                    return Ok(());
                }
                response.unique = None;
            } else {
                self.responses.push(Response {
                    unique: Some(operation),
                    total: false,
                    referenced: false,
                });
            }
            Some(index)
        } else {
            None
        };
        let model = row.kind == "model_request";
        let entry = Operation {
            observed: true,
            group,
            response,
            model,
            total: false,
            referenced: false,
        };
        if index == self.direct.len() {
            self.direct.push(entry);
        } else {
            self.direct[index] = entry;
        }
        self.observed += 1;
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
        visit(row, &mut cache.intervals)
    }

    /// Attribution needs an unambiguous response, while provider coverage
    /// counts either explicit identity even if the responses collide.
    fn resolve(&mut self, token: Reference<'_>) -> Option<Resolved> {
        if self.fallback || self.metrics == MAX_METRICS {
            self.fallback = true;
            return None;
        }
        self.metrics += 1;
        let direct = token
            .operation_id
            .and_then(|id| self.operation_ids.get(id))
            .filter(|&id| self.direct[id as usize].observed);
        if let Some(id) = direct {
            self.direct[id as usize].total |= token.total;
        } else if token.uncaptured
            && self.late.rows.is_empty()
            && let Some(id) = token.operation_id
            && !self.missing.contains(id)
        {
            self.bytes += id.len();
            if self.bytes > MAX_BYTES {
                self.fallback = true;
                return None;
            }
            self.missing.insert(id.to_owned());
        }
        let response = token
            .response_id
            .and_then(|id| self.response_ids.get(id))
            .and_then(|index| {
                let entry = &mut self.responses[index as usize];
                entry.total |= token.total;
                entry.unique
            });
        // A newly resolved direct ID could conflict with this previously
        // unique response, even if the late operation carries no work.
        if token.uncaptured
            && direct.is_none()
            && token.operation_id.is_some()
            && response.is_some()
        {
            self.late.response_match = true;
        }
        Some(Resolved {
            operation: direct.or(response)?,
            provider_only: direct.is_none(),
            conflict: direct.zip(response).is_some_and(|(a, b)| a != b),
        })
    }

    /// The caller applies TOKEN_PREDICATE before visiting a measurement and
    /// commits its aggregate only if finish_tokens accepts the whole scope.
    pub(super) fn observe_token(
        &mut self,
        token: &BorrowedMetric<'_>,
        visit: impl FnOnce(TokenDimensions<'_>) -> Result<()>,
    ) -> Result<()> {
        if self.prefix.is_some() {
            self.track_metric(token)?;
        }
        let resolved = self.resolve(Reference {
            operation_id: token.operation_id,
            response_id: token.response_id,
            total: token.provider_total_tokens.is_some(),
            uncaptured: token.work_native_project_id.is_none(),
        });
        if self.fallback {
            return Ok(());
        }
        let mut work = if token.work_native_project_id.is_some() {
            [
                token.work_native_project_id,
                token.workstream_id,
                token.work_outcome_id,
            ]
        } else {
            [None; 3]
        };
        let [phase, activity, classification] = if let Some(link) = resolved {
            let group = self.direct[link.operation as usize].group;
            let fields = &self.statistics.groups[group as usize].dimensions;
            // Conflicts suppress inferred work only. The direct operation
            // still owns activity, and captured work always takes precedence.
            if !link.conflict && token.work_native_project_id.is_none() {
                work = [
                    fields[8].as_deref(),
                    fields[9].as_deref(),
                    fields[10].as_deref(),
                ];
            }
            [
                fields[5].as_deref(),
                fields[6].as_deref(),
                fields[7].as_deref(),
            ]
        } else if !self.corrections.is_empty()
            && let Some(id) = token.operation_id
            && let Some(index) = self.operation_ids.get(id)
            && let Some(fields) = self.corrections.get(index as usize)
        {
            fields.each_ref().map(Option::as_deref)
        } else {
            [None; 3]
        };
        if !self.late.rows.is_empty() && token.work_native_project_id.is_none() {
            work = self.late_work(token);
        }
        visit(TokenDimensions {
            phase: phase.or(token.phase).unwrap_or("unknown"),
            activity: activity.or(token.activity).unwrap_or("unknown"),
            classification: classification.or(token.classification).unwrap_or("unknown"),
            work_native_project_id: work[0],
            workstream_id: work[1],
            work_outcome_id: work[2],
        })
    }

    /// Packed measurements already resolved their links. Keep only the
    /// bounded groups once the same late-reference proof has succeeded.
    pub(super) fn finish_tokens(
        mut self,
        needs_lookup: impl FnOnce(&mut Vec<String>) -> Result<bool>,
    ) -> Result<Option<(u64, Vec<Group>)>> {
        Ok(self
            .model_coverage(needs_lookup)?
            .map(|uncovered| (uncovered, self.statistics.groups)))
    }

    /// Run on the primary connection after pricing is complete.
    pub(super) fn finish(
        mut self,
        connection: &Connection,
        needs_lookup: impl FnOnce(&mut Vec<String>) -> Result<bool>,
    ) -> Result<Option<u64>> {
        check()?;
        if self.fallback {
            return Ok(None);
        }
        let Some(links) = tables::read(connection, &mut self)? else {
            return Ok(None);
        };
        let Some(uncovered) = self.model_coverage(needs_lookup)? else {
            return Ok(None);
        };
        tables::write(
            connection,
            &self.statistics.groups,
            &self.operation_ids,
            &links,
        )?;
        let written: usize = connection
            .query_row("SELECT count(*) FROM report_slice.token_links", [], |row| {
                row.get(0)
            })
            .map_err(query_error)?;
        if written != self.metrics {
            return Err(invalid("incomplete chat token links"));
        }
        Ok(Some(uncovered))
    }

    /// A late operation can change response uniqueness for unrelated
    /// measurements. Check all missing IDs before publishing any results.
    fn model_coverage(
        &mut self,
        needs_lookup: impl FnOnce(&mut Vec<String>) -> Result<bool>,
    ) -> Result<Option<u64>> {
        check()?;
        if self.fallback
            || (!self.missing.is_empty() && needs_lookup(&mut self.missing.drain().collect())?)
        {
            return Ok(None);
        }
        let uncovered = self
            .direct
            .iter()
            .filter(|op| {
                op.model
                    && !op.total
                    && op
                        .response
                        .is_none_or(|id| !self.responses[id as usize].total)
            })
            .count() as u64;
        check()?;
        Ok(Some(uncovered))
    }
}
