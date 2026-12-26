//! Thread-local blocks of immutable operations. A block holds its own
//! sequence/time origins and a dictionary of dimension tuples. Each run of
//! operations sharing a tuple carries its index and count. The first use
//! of an index defines that tuple inline.
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;

use super::timeline_scan;
use super::timeline_scan::BorrowedOperation;
use crate::Result;
use crate::StorageError;
use crate::TimeRange;
use crate::read_cancel::check;
use crate::review_accelerator::MAX_BLOCK_BYTES;
use crate::review_accelerator::ThreadWriter;
use crate::review_state::invalid;

pub(crate) const VERSION: u32 = 1;
const MAX_GROUPS: usize = 1024;
const DIMENSIONS: usize = 11;
const TERMINAL: u8 = 1;
const WIDE: u8 = 2;
const START: u8 = 4;
const END: u8 = 8;
const ATTEMPT: u8 = 16;
const RESPONSE: u8 = 32;
const RETRY: u8 = 64;
const REWORK: u8 = 128;

// Zero is absent, one is a present empty string. All other lengths include
// the same bias so no byte pattern or text value has to be reserved.
fn put_text(bytes: &mut Vec<u8>, text: Option<&str>) -> Result<()> {
    let value = text.unwrap_or_default().as_bytes();
    if bytes.len() + 4 + value.len() > MAX_BLOCK_BYTES {
        return Err(invalid("operation exceeds packed block limit"));
    }
    let size = value.len() as u32 + u32::from(text.is_some());
    bytes.extend_from_slice(&size.to_le_bytes());
    bytes.extend_from_slice(value);
    Ok(())
}

#[derive(Default)]
struct Block {
    thread: String,
    bytes: Vec<u8>,
    labels: Vec<u8>,
    groups: HashMap<Vec<u8>, u16>,
    last: Option<u16>,
    count_offset: usize,
    count: u32,
    rows: u32,
    sequence: u64,
    timestamp: i64,
}

impl Block {
    fn flush(&mut self, append: &mut impl FnMut(&str, &[u8]) -> Result<()>) -> Result<()> {
        if self.rows != 0 {
            self.bytes[4..8].copy_from_slice(&self.rows.to_le_bytes());
            self.bytes[8..10].copy_from_slice(&(self.groups.len() as u16).to_le_bytes());
            append(&self.thread, &self.bytes)?;
            self.bytes.clear();
            self.groups.clear();
            self.last = None;
            self.rows = 0;
        }
        Ok(())
    }

    fn push(
        &mut self,
        append: &mut impl FnMut(&str, &[u8]) -> Result<()>,
        sequence: u64,
        row: BorrowedOperation<'_>,
    ) -> Result<()> {
        let Some(thread) = row.thread_id else {
            return Ok(());
        };
        let dimensions: [Option<&str>; DIMENSIONS] = [
            Some(row.kind),
            row.repository_id,
            row.tool,
            row.phase,
            row.activity,
            row.classification,
            row.outcome,
            row.agent_id,
            row.work_native_project_id,
            row.workstream_id,
            row.work_outcome_id,
        ];
        self.labels.clear();
        for field in dimensions {
            put_text(&mut self.labels, field)?;
        }
        let links = [
            row.response_id,
            row.retry_of_operation_id,
            row.rework_of_operation_id,
        ];
        // Reserve a new group header, full-width fields and all four text
        // lengths. The common record needs only 17 bytes plus the ID.
        let bound = 6
            + self.labels.len()
            + 1
            + 24
            + 8
            + 4 * 4
            + row.operation_id.len()
            + links
                .iter()
                .flatten()
                .map(|value| value.len())
                .sum::<usize>();
        if self.thread != thread
            || self.groups.len() == MAX_GROUPS
            || self.bytes.len() + bound > MAX_BLOCK_BYTES
        {
            self.flush(append)?;
        }
        if self.rows == 0 {
            thread.clone_into(&mut self.thread);
            self.sequence = sequence;
            self.timestamp = row.started_at_ms.or(row.ended_at_ms).unwrap_or_default();
            self.bytes.extend_from_slice(&VERSION.to_le_bytes());
            self.bytes.extend_from_slice(&[0; 6]);
            self.bytes.extend_from_slice(&sequence.to_le_bytes());
            self.bytes.extend_from_slice(&self.timestamp.to_le_bytes());
        }
        let known = self.groups.get(&self.labels).copied();
        let group = known.unwrap_or(self.groups.len() as u16);
        if self.last != Some(group) {
            self.bytes.extend_from_slice(&group.to_le_bytes());
            self.count_offset = self.bytes.len();
            self.bytes.extend_from_slice(&[0; 4]);
            self.count = 0;
            self.last = Some(group);
            if known.is_none() {
                self.groups.insert(self.labels.clone(), group);
                self.bytes.extend_from_slice(&self.labels);
            }
        }
        self.count += 1;
        self.bytes[self.count_offset..self.count_offset + 4]
            .copy_from_slice(&self.count.to_le_bytes());
        self.rows += 1;
        let start = row.started_at_ms.unwrap_or(self.timestamp);
        let end = row.ended_at_ms.unwrap_or(self.timestamp);
        let mut flags = 0;
        for (present, bit) in [
            (row.terminal_observed, TERMINAL),
            (row.started_at_ms.is_some(), START),
            (row.ended_at_ms.is_some(), END),
            (row.attempt_number.is_some(), ATTEMPT),
            (row.response_id.is_some(), RESPONSE),
            (row.retry_of_operation_id.is_some(), RETRY),
            (row.rework_of_operation_id.is_some(), REWORK),
        ] {
            if present {
                flags |= bit;
            }
        }
        let deltas = [
            i128::from(sequence) - i128::from(self.sequence),
            i128::from(start) - i128::from(self.timestamp),
            i128::from(end) - i128::from(self.timestamp),
        ];
        if let [Ok(address), Ok(begin), Ok(finish)] = deltas.map(i32::try_from) {
            self.bytes.push(flags);
            for delta in [address, begin, finish] {
                self.bytes.extend_from_slice(&delta.to_le_bytes());
            }
        } else {
            self.bytes.push(flags | WIDE);
            self.bytes.extend_from_slice(&sequence.to_le_bytes());
            self.bytes.extend_from_slice(&start.to_le_bytes());
            self.bytes.extend_from_slice(&end.to_le_bytes());
        }
        put_text(&mut self.bytes, Some(row.operation_id))?;
        if let Some(attempt) = row.attempt_number {
            self.bytes.extend_from_slice(&attempt.to_le_bytes());
        }
        for link in links.into_iter().flatten() {
            put_text(&mut self.bytes, Some(link))?;
        }
        if self.bytes.len() > MAX_BLOCK_BYTES {
            return Err(invalid("operation exceeds packed block limit"));
        }
        Ok(())
    }
}

pub(crate) fn pack(source: &Path, sink: &mut ThreadWriter) -> Result<()> {
    let mut block = Block::default();
    let mut append = |thread: &str, bytes: &[u8]| sink.append(thread, bytes);
    timeline_scan::visit_timeline(source, |sequence, row| {
        block.push(&mut append, sequence, row)
    })?;
    block.flush(&mut append)
}

fn malformed() -> StorageError {
    invalid("invalid packed operation block")
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = bytes.split_first_chunk().ok_or_else(malformed)?;
    *bytes = rest;
    Ok(*value)
}

fn text<'a>(bytes: &mut &'a [u8]) -> Result<Option<&'a str>> {
    let length = u32::from_le_bytes(take(bytes)?) as usize;
    if length == 0 {
        return Ok(None);
    }
    let (value, rest) = bytes.split_at_checked(length - 1).ok_or_else(malformed)?;
    *bytes = rest;
    Ok(Some(std::str::from_utf8(value).map_err(|_| malformed())?))
}

fn link<'a>(bytes: &mut &'a [u8], flags: u8, bit: u8) -> Result<Option<&'a str>> {
    if flags & bit == 0 {
        return Ok(None);
    }
    Ok(Some(text(bytes)?.ok_or_else(malformed)?))
}

/// All text borrows the checked block. Only the bounded table of dimension
/// references is allocated. Each entry owns its reduction state for exactly
/// this block, including nonadjacent runs. Discard partial results on failure.
pub(crate) fn decode<G: Default>(
    mut bytes: &[u8],
    thread: &str,
    excluded: &HashSet<u64>,
    range: TimeRange,
    visit: &mut impl FnMut(u64, &BorrowedOperation<'_>, &mut G) -> Result<()>,
) -> Result<()> {
    check()?;
    if bytes.len() > MAX_BLOCK_BYTES || u32::from_le_bytes(take(&mut bytes)?) != VERSION {
        return Err(malformed());
    }
    let mut remaining = u32::from_le_bytes(take(&mut bytes)?) as usize;
    let groups = u16::from_le_bytes(take(&mut bytes)?) as usize;
    let sequence = u64::from_le_bytes(take(&mut bytes)?);
    let timestamp = i64::from_le_bytes(take(&mut bytes)?);
    if groups == 0 || groups > MAX_GROUPS || groups > remaining || remaining > bytes.len() / 17 {
        return Err(malformed());
    }
    let mut dictionary = Vec::with_capacity(groups);
    while remaining != 0 {
        let group = u16::from_le_bytes(take(&mut bytes)?) as usize;
        let count = u32::from_le_bytes(take(&mut bytes)?) as usize;
        if group >= groups || count == 0 || count > remaining {
            return Err(malformed());
        }
        if group == dictionary.len() {
            let mut labels = [None; DIMENSIONS];
            for label in &mut labels {
                *label = text(&mut bytes)?;
            }
            let [
                kind,
                repository_id,
                tool,
                phase,
                activity,
                classification,
                outcome,
                agent_id,
                work_native_project_id,
                workstream_id,
                work_outcome_id,
            ] = labels;
            // Only the fields following work_outcome_id vary within a run.
            // Overwrite all of them before visiting any selected operation.
            let row = BorrowedOperation {
                kind: kind.ok_or_else(malformed)?,
                thread_id: Some(thread),
                repository_id,
                tool,
                phase,
                activity,
                classification,
                outcome,
                agent_id,
                work_native_project_id,
                workstream_id,
                work_outcome_id,
                operation_id: "",
                response_id: None,
                started_at_ms: None,
                ended_at_ms: None,
                terminal_observed: false,
                attempt_number: None,
                retry_of_operation_id: None,
                rework_of_operation_id: None,
            };
            dictionary.push((row, G::default()));
        }
        let (row, state) = dictionary.get_mut(group).ok_or_else(malformed)?;
        for _ in 0..count {
            if remaining.is_multiple_of(1024) {
                check()?;
            }
            remaining -= 1;
            let [flags] = take(&mut bytes)?;
            let (first_sequence, start, end) = if flags & WIDE == 0 {
                let address = i32::from_le_bytes(take(&mut bytes)?);
                let begin = i32::from_le_bytes(take(&mut bytes)?);
                let finish = i32::from_le_bytes(take(&mut bytes)?);
                (
                    sequence
                        .checked_add_signed(i64::from(address))
                        .ok_or_else(malformed)?,
                    timestamp
                        .checked_add(i64::from(begin))
                        .ok_or_else(malformed)?,
                    timestamp
                        .checked_add(i64::from(finish))
                        .ok_or_else(malformed)?,
                )
            } else {
                (
                    u64::from_le_bytes(take(&mut bytes)?),
                    i64::from_le_bytes(take(&mut bytes)?),
                    i64::from_le_bytes(take(&mut bytes)?),
                )
            };
            if first_sequence == 0 {
                return Err(malformed());
            }
            let started_at_ms = (flags & START != 0).then_some(start);
            let ended_at_ms = (flags & END != 0).then_some(end);
            let operation_id = text(&mut bytes)?.ok_or_else(malformed)?;
            // Most grouped tool and wait records have no individual links.
            // Clear all four fields together after a linked record.
            let (attempt_number, response_id, retry_of_operation_id, rework_of_operation_id) =
                if flags & (ATTEMPT | RESPONSE | RETRY | REWORK) == 0 {
                    (None, None, None, None)
                } else {
                    let attempt = if flags & ATTEMPT == 0 {
                        None
                    } else {
                        Some(u64::from_le_bytes(take(&mut bytes)?))
                    };
                    (
                        attempt,
                        link(&mut bytes, flags, RESPONSE)?,
                        link(&mut bytes, flags, RETRY)?,
                        link(&mut bytes, flags, REWORK)?,
                    )
                };
            if range.start_ms() >= range.end_ms()
                || !timeline_scan::includes(
                    excluded,
                    range,
                    first_sequence,
                    started_at_ms,
                    ended_at_ms,
                )
            {
                continue;
            }
            row.operation_id = operation_id;
            row.response_id = response_id;
            row.started_at_ms = started_at_ms;
            row.ended_at_ms = ended_at_ms;
            row.terminal_observed = flags & TERMINAL != 0;
            row.attempt_number = attempt_number;
            row.retry_of_operation_id = retry_of_operation_id;
            row.rework_of_operation_id = rework_of_operation_id;
            visit(first_sequence, row, state)?;
        }
    }
    if !bytes.is_empty() || dictionary.len() != groups {
        return Err(malformed());
    }
    check()
}

#[cfg(test)]
#[path = "report_packed_operations_tests.rs"]
mod tests;
