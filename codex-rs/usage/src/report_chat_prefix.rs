//! An operation prefix belongs to the caller's verified immutable input
//! selection. Only a fresh fold can save it. A resumed fold completes the
//! operation dictionary before resolving any new token observations.
use duckdb::Connection;

use super::Group;
use super::Ids;
use super::MAX_BYTES;
use super::MAX_GROUPS;
use super::MAX_METRICS;
use super::MAX_OPERATIONS;
use super::Operation;
use super::Operations;
use super::Response;
use crate::Result;
use crate::TimeRange;
use crate::read_cancel::check;
use crate::reader_query::query_error;
use crate::report_query::checkpoint;
use crate::report_query::checkpoint::put;
use crate::report_query::checkpoint::put_json;
use crate::report_query::checkpoint::take;
use crate::report_query::checkpoint::take_json;
use crate::report_query::packed_metrics::BorrowedMetric;
use crate::review_state::invalid;

// Reserve space for IDs named only by metrics. An overfull guard must
// reject the checkpoint, never silently omit references.
const MAX_IDS: usize = MAX_OPERATIONS + MAX_GROUPS + MAX_METRICS;
const OBSERVED: u32 = 1 << 31;
const TOTAL: u32 = 1 << 30;
const REFERENCED: u32 = 1 << 29;
const MISSING: u32 = 1 << 28;
const _: () = assert!(MAX_IDS < MISSING as usize && MAX_GROUPS <= 1 << 16);

impl Operations {
    pub(in crate::report_query) fn for_prefix(
        db: &Connection,
        range: TimeRange,
        expected_operations: u64,
    ) -> Result<Self> {
        let mut operations = Self::new(db, range, expected_operations)?;
        if operations.fallback {
            return Err(invalid("chat prefix correction capacity exceeded"));
        }
        let mut corrections = Vec::new();
        if !operations.corrections.is_empty() {
            // Include record identity, sequence and observation time even
            // when the effective labels of a new correction are unchanged.
            let mut statement = db.prepare(
                "SELECT to_json(c)::VARCHAR FROM selected_classifications c ORDER BY c.operation_id",
            ).map_err(query_error)?;
            let rows = statement
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(query_error)?;
            let mut count = 0;
            for row in rows {
                check()?;
                put(&mut corrections, row.map_err(query_error)?.as_bytes())?;
                count += 1;
            }
            if count != operations.corrections.len() {
                return Err(invalid("incomplete chat prefix corrections"));
            }
        }
        operations.prefix = Some(corrections);
        Ok(operations)
    }

    /// Also called for measurements outside the token predicate. A direct
    /// attribution can still become conflicting when a response arrives.
    /// Use the exact dictionary even for IDs with no operation yet.
    pub(in crate::report_query) fn track_metric(&mut self, row: &BorrowedMetric<'_>) -> Result<()> {
        if self.prefix.is_none() || self.fallback {
            return Ok(());
        }
        if let Some(key) = row.operation_id {
            if key.len() > MAX_BYTES - self.bytes || self.direct.len() >= MAX_IDS {
                self.fallback = true;
                return Ok(());
            }
            let index = self.operation_ids.intern(key)? as usize;
            if index == self.direct.len() {
                self.bytes += key.len();
                self.direct.push(Operation::default());
            }
            self.direct[index].referenced = true;
        }
        if let Some(key) = row.response_id {
            if key.len() > MAX_BYTES - self.bytes || self.responses.len() >= MAX_IDS {
                self.fallback = true;
                return Ok(());
            }
            let index = self.response_ids.intern(key)? as usize;
            if index == self.responses.len() {
                self.bytes += key.len();
                self.responses.push(Response::default());
            }
            self.responses[index].referenced = true;
        }
        Ok(())
    }

    pub(in crate::report_query) fn prefix_invalid(&self) -> bool {
        self.fallback
    }

    pub(in crate::report_query) fn save_prefix(&self, out: &mut Vec<u8>) -> Result<()> {
        check()?;
        let corrections = self
            .prefix
            .as_deref()
            .filter(|_| !self.fallback)
            .ok_or_else(|| invalid("incomplete chat operation prefix"))?;
        put(out, corrections)?;
        put_json(
            out,
            &[
                self.observed,
                self.metrics,
                self.bytes,
                self.statistics.groups.len(),
            ],
        )?;
        for group in &self.statistics.groups {
            check()?;
            put_json(out, group)?;
        }

        // Six bytes per operation. Response uniqueness and model identity
        // follow exactly from the saved links and group kinds.
        let mut direct = Vec::with_capacity(6 * self.direct.len());
        for (index, op) in self.direct.iter().enumerate() {
            if index.is_multiple_of(4096) {
                check()?;
            }
            let mut flags = op.response.map_or(0, |id| id + 1);
            if op.observed {
                flags |= OBSERVED;
            } else if self.missing.contains(self.operation_ids.name(index as u32)) {
                flags |= MISSING;
            }
            if op.total {
                flags |= TOTAL;
            }
            if op.referenced {
                flags |= REFERENCED;
            }
            direct.extend_from_slice(&(op.group as u16).to_le_bytes());
            direct.extend_from_slice(&flags.to_le_bytes());
        }
        put(out, &direct)?;
        let responses = self
            .responses
            .iter()
            .map(|r| u8::from(r.total) | (u8::from(r.referenced) << 1))
            .collect::<Vec<_>>();
        put(out, &responses)?;
        self.operation_ids.save(out)?;
        self.response_ids.save(out)
    }

    pub(in crate::report_query) fn restore_prefix(
        db: &Connection,
        range: TimeRange,
        input: &mut &[u8],
    ) -> Result<Self> {
        if input.len() > checkpoint::MAX_BYTES {
            return Err(invalid("oversized chat operation prefix"));
        }
        let mut operations = Self::for_prefix(db, range, /*expected_operations*/ 0)?;
        if operations.prefix.take().as_deref() != Some(take(input)?) {
            return Err(invalid("chat prefix classifications changed"));
        }
        let [observed, metrics, bytes, groups]: [usize; 4] = take_json(input)?;
        if observed > MAX_OPERATIONS
            || metrics > MAX_METRICS
            || bytes > MAX_BYTES
            || groups > MAX_GROUPS
        {
            return Err(invalid("invalid chat prefix counters"));
        }
        operations.metrics = metrics;
        for index in 0..groups {
            check()?;
            let group: Group = take_json(input)?;
            let dimensions = group.dimensions.each_ref().map(Option::as_deref);
            let counts = group.counts;
            if counts[0] == 0
                || counts[0] > observed as u64
                || counts[2..].iter().any(|&count| count > counts[0])
                || operations
                    .statistics
                    .group(dimensions, &mut operations.bytes)
                    != Some(index as u32)
            {
                return Err(invalid("invalid chat prefix statistics"));
            }
            operations.statistics.groups[index].counts = counts;
        }
        let (direct, extra) = take(input)?.as_chunks::<6>();
        let responses = take(input)?;
        if !extra.is_empty()
            || direct.len() > MAX_IDS
            || responses.len() > MAX_IDS
            || direct.len() < operations.corrections.len()
        {
            return Err(invalid("invalid chat prefix dictionaries"));
        }
        let operation_ids = Ids::restore(input, direct.len())?;
        let response_ids = Ids::restore(input, responses.len())?;
        for id in 0..operations.corrections.len() as u32 {
            if operations.operation_ids.name(id) != operation_ids.name(id) {
                return Err(invalid("invalid chat prefix correction ID"));
            }
        }
        operations.operation_ids = operation_ids;
        operations.response_ids = response_ids;
        // Leave space for a small journal tail without reallocating and
        // copying the entire immutable prefix on its first insertion.
        operations.responses.reserve(responses.len() + 256);
        for (index, &flags) in responses.iter().enumerate() {
            if index.is_multiple_of(4096) {
                check()?;
            }
            if !matches!(flags, 0 | 2 | 3) {
                return Err(invalid("invalid chat prefix response flags"));
            }
            operations.responses.push(Response {
                unique: None,
                total: flags & 1 != 0,
                referenced: flags & 2 != 0,
            });
        }

        let mut counts = vec![0_u64; groups];
        let mut seen = vec![false; responses.len()];
        operations.direct.clear();
        operations.direct.reserve(direct.len() + 1024);
        for (index, &[a, b, c, d, e, f]) in direct.iter().enumerate() {
            if index.is_multiple_of(4096) {
                check()?;
            }
            let group = u32::from(u16::from_le_bytes([a, b]));
            let flags = u32::from_le_bytes([c, d, e, f]);
            let response = (flags & (MISSING - 1)).checked_sub(1);
            let observed = flags & OBSERVED != 0;
            let referenced = flags & REFERENCED != 0;
            let total = flags & TOTAL != 0;
            let missing = flags & MISSING != 0;
            let name = operations.operation_ids.name(index as u32);
            let mut model = false;
            if observed {
                if group as usize >= groups || missing || (total && !referenced) {
                    return Err(invalid("invalid chat prefix operation group"));
                }
                model = operations.statistics.groups[group as usize].dimensions[3].as_deref()
                    == Some("model_request");
                operations.observed += 1;
                counts[group as usize] += 1;
                operations.bytes += name.len();
                if let Some(id) = response {
                    let entry = operations
                        .responses
                        .get_mut(id as usize)
                        .ok_or_else(|| invalid("invalid chat prefix response link"))?;
                    entry.unique = (!seen[id as usize]).then_some(index as u32);
                    seen[id as usize] = true;
                    operations.bytes += operations.response_ids.name(id).len();
                }
            } else {
                if group != 0
                    || response.is_some()
                    || total
                    || (!referenced && (missing || index >= operations.corrections.len()))
                {
                    return Err(invalid("invalid chat prefix reserved ID"));
                }
                if index >= operations.corrections.len() {
                    operations.bytes += name.len();
                }
                if missing {
                    operations.bytes += name.len();
                    operations.missing.insert(name.to_owned());
                }
            }
            if operations.bytes > bytes || operations.missing.len() > metrics {
                return Err(invalid("chat prefix operation budget exceeded"));
            }
            operations.direct.push(Operation {
                observed,
                group,
                response,
                model,
                total,
                referenced,
            });
        }
        for (index, matched) in seen.into_iter().enumerate() {
            if !matched {
                if !operations.responses[index].referenced {
                    return Err(invalid("invalid chat prefix reserved response"));
                }
                operations.bytes += operations.response_ids.name(index as u32).len();
            }
        }
        if operations.observed != observed
            || operations.bytes != bytes
            || counts
                .iter()
                .zip(&operations.statistics.groups)
                .any(|(&n, group)| n != group.counts[0])
        {
            return Err(invalid("inconsistent chat prefix counters"));
        }
        check()?;
        Ok(operations)
    }
}

#[cfg(test)]
#[path = "report_chat_prefix_tests.rs"]
mod tests;
