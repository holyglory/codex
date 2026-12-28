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
        let operations = Self::with_corrections(
            db,
            range,
            expected_operations,
            super::Corrections::WithSource,
        )?;
        if operations.fallback {
            return Err(invalid("chat prefix correction capacity exceeded"));
        }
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

    /// Transfer the restored aliases to the concurrent exclusion check.
    /// Exact operation IDs and their referenced flags stay in the dictionary.
    /// Every new unresolved ID, even a repeat, gets a separate suffix check.
    pub(in crate::report_query) fn take_prefix_aliases(&mut self) -> Vec<u64> {
        self.missing
            .drain()
            .map(|name| {
                self.bytes -= name.len();
                crate::id_hash(&name)
            })
            .collect()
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

    pub(in crate::report_query) fn restore_prefix<'a, T: Send>(
        db: &Connection,
        range: TimeRange,
        input: &mut &'a [u8],
        remaining: impl FnOnce(&mut &'a [u8]) -> Result<T> + Send,
    ) -> Result<(Self, T)> {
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
        // Locate both ID dictionaries without decoding the group JSON yet.
        let mut statistics = *input;
        for _ in 0..groups {
            take(input)?;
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
        // Each dictionary has one text and one offset section. Bound the
        // ID reader to those bytes so a second reader can validate spans
        // and totals without waiting for the cold index build.
        let names = *input;
        for _ in 0..4 {
            take(input)?;
        }
        let mut names = &names[..names.len() - input.len()];
        let mut restore = || {
            Ids::restore_pair(
                &mut names,
                direct.len(),
                responses.len(),
                |response_ids, operation_bytes| {
                    let mut remaining =
                        operations.restore_groups(&mut statistics, groups, observed)?;
                    // Every name contributes its length once. Correction names
                    // are already charged and must match exactly after the join.
                    operations.bytes += operation_bytes
                        .checked_sub(operations.operation_ids.text_bytes())
                        .ok_or_else(|| invalid("invalid chat prefix correction ID"))?;
                    operations.bytes += response_ids.text_bytes();
                    operations.response_ids = response_ids;
                    operations.restore_links(direct, responses, &mut remaining, bytes)
                },
            )
        };
        let ((operation_ids, first_missing), tail) = if direct.len() >= super::ids::PARALLEL_IDS {
            crate::read_cancel::parallel_read(restore, || remaining(input))?
        } else {
            (restore()?, remaining(input)?)
        };
        if !names.is_empty() {
            return Err(invalid("incomplete chat prefix ID read"));
        }
        for id in 0..operations.corrections.len() as u32 {
            if id.is_multiple_of(4096) {
                check()?;
            }
            if operations.operation_ids.name(id) != operation_ids.name(id) {
                return Err(invalid("invalid chat prefix correction ID"));
            }
        }
        operations.operation_ids = operation_ids;
        // A missing ID needs its exact validated text for late work lookup.
        // These are normally reserved after the observed operations. Revisit
        // only that suffix instead of allocating a second list of indices.
        for (index, &[_, _, c, d, e, f]) in direct.iter().enumerate().skip(first_missing) {
            if index.is_multiple_of(4096) {
                check()?;
            }
            if u32::from_le_bytes([c, d, e, f]) & MISSING != 0 {
                let name = operations.operation_ids.name(index as u32);
                operations.bytes += name.len();
                if operations.bytes > bytes || operations.missing.len() >= metrics {
                    return Err(invalid("chat prefix operation budget exceeded"));
                }
                operations.missing.insert(name.to_owned());
            }
        }
        if operations.observed != observed || operations.bytes != bytes {
            return Err(invalid("inconsistent chat prefix counters"));
        }
        check()?;
        Ok((operations, tail))
    }

    fn restore_groups(
        &mut self,
        input: &mut &[u8],
        groups: usize,
        observed: usize,
    ) -> Result<Vec<(u64, bool)>> {
        // Keep the remaining count and model flag together. Repeated
        // operations need neither the group labels nor the full ID strings.
        let mut remaining = Vec::with_capacity(groups);
        self.statistics.groups.reserve(groups);
        self.statistics.buckets.reserve(groups);
        for index in 0..groups {
            check()?;
            let group: Group = take_json(input)?;
            let model = group.dimensions[3].as_deref() == Some("model_request");
            let counts = group.counts;
            if counts[0] == 0
                || counts[0] > observed as u64
                || counts[2..].iter().any(|&count| count > counts[0])
                || self.statistics.group(group.dimensions, &mut self.bytes) != Some(index as u32)
            {
                return Err(invalid("invalid chat prefix statistics"));
            }
            remaining.push((counts[0], model));
            self.statistics.groups[index].counts = counts;
        }
        Ok(remaining)
    }

    fn restore_links(
        &mut self,
        direct: &[[u8; 6]],
        responses: &[u8],
        remaining: &mut [(u64, bool)],
        bytes: usize,
    ) -> Result<usize> {
        // Leave space for a small journal tail without reallocating and
        // copying the entire immutable prefix on its first insertion.
        self.responses.reserve(responses.len() + 256);
        for (index, &flags) in responses.iter().enumerate() {
            if index.is_multiple_of(4096) {
                check()?;
            }
            if !matches!(flags, 0 | 2 | 3) {
                return Err(invalid("invalid chat prefix response flags"));
            }
            self.responses.push(Response {
                unique: None,
                total: flags & 1 != 0,
                referenced: flags & 2 != 0,
            });
        }

        let mut seen = vec![false; responses.len()];
        self.direct.clear();
        self.direct.reserve(direct.len() + 1024);
        let mut first_missing = direct.len();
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
            let mut model = false;
            if observed {
                let Some((count, is_model)) = remaining.get_mut(group as usize) else {
                    return Err(invalid("invalid chat prefix operation group"));
                };
                if *count == 0 || missing || (total && !referenced) {
                    return Err(invalid("invalid chat prefix operation"));
                }
                *count -= 1;
                model = *is_model;
                self.observed += 1;
                if index < self.corrections.len() {
                    self.bytes += self.operation_ids.byte_len(index as u32);
                }
                if let Some(id) = response {
                    let entry = self
                        .responses
                        .get_mut(id as usize)
                        .ok_or_else(|| invalid("invalid chat prefix response link"))?;
                    if seen[id as usize] {
                        entry.unique = None;
                        self.bytes += self.response_ids.byte_len(id);
                    } else {
                        entry.unique = Some(index as u32);
                        seen[id as usize] = true;
                    }
                }
            } else {
                if group != 0
                    || response.is_some()
                    || total
                    || (!referenced && (missing || index >= self.corrections.len()))
                {
                    return Err(invalid("invalid chat prefix reserved ID"));
                }
                if missing {
                    first_missing = first_missing.min(index);
                }
            }
            if self.bytes > bytes {
                return Err(invalid("chat prefix operation budget exceeded"));
            }
            self.direct.push(Operation {
                observed,
                group,
                response,
                model,
                total,
                referenced,
            });
        }
        for (matched, response) in seen.into_iter().zip(&self.responses) {
            if !matched && !response.referenced {
                return Err(invalid("invalid chat prefix reserved response"));
            }
        }
        if remaining.iter().any(|&(n, _)| n != 0) {
            return Err(invalid("inconsistent chat prefix counters"));
        }
        Ok(first_missing)
    }
}

#[cfg(test)]
#[path = "report_chat_prefix_tests.rs"]
mod tests;
