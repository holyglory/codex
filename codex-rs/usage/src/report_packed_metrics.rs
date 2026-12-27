//! Optional compact copy of an immutable thread's prepriced measurements.
//! Each block stores every row in order, even a repeated record or coverage
//! observation. Only adjacent dimension labels are shared within a block.
use std::ops::Range;
use std::path::Path;

use crate::Result;
use crate::read_cancel::check;
use crate::review_accelerator::MAX_BLOCK_BYTES;
use crate::review_accelerator::ThreadWriter;
use crate::review_state::invalid;
use crate::review_storage::query_error;
use crate::review_storage::quoted;

#[path = "report_packed_metrics_arrow.rs"]
mod arrow;
#[path = "report_packed_metrics_captured.rs"]
mod captured;
#[cfg(test)]
pub(crate) use arrow::fresh;
pub(crate) use captured::fresh_append;

pub(crate) const VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BorrowedMetric<'a> {
    pub(crate) record_id: &'a str,
    pub(crate) observed_at_ms: i64,
    pub(crate) operation_id: Option<&'a str>,
    pub(crate) response_id: Option<&'a str>,
    pub(crate) event: Option<&'a str>,
    pub(crate) coverage: Option<&'a str>,
    pub(crate) phase: Option<&'a str>,
    pub(crate) activity: Option<&'a str>,
    pub(crate) classification: Option<&'a str>,
    pub(crate) work_native_project_id: Option<&'a str>,
    pub(crate) workstream_id: Option<&'a str>,
    pub(crate) work_outcome_id: Option<&'a str>,
    pub(crate) input_tokens: Option<u64>,
    pub(crate) cached_input_tokens: Option<u64>,
    pub(crate) output_tokens: Option<u64>,
    pub(crate) reasoning_output_tokens: Option<u64>,
    pub(crate) provider_total_tokens: Option<u64>,
    pub(crate) cache_write_input_tokens: Option<u64>,
    pub(crate) missing_observations: Option<u64>,
    pub(crate) observation_count: Option<u64>,
    pub(crate) provider_total_unknowns: Option<u64>,
    pub(crate) cache_write_unknowns: Option<u64>,
    pub(crate) missing_observations_sum: Option<u64>,
    pub(crate) actual_billing_micros: Option<u64>,
    /// Prompt, context, cache, compaction count, window capacity.
    pub(crate) context: [Option<u64>; 5],
    pub(crate) window_class: Option<&'a str>,
    pub(crate) has_provenance: bool,
    /// Same order as `cost_rollup::IDENTITY`.
    pub(crate) identity: [Option<&'a str>; 14],
    /// Estimate, uncached input, cached input, cache write, output, reasoning.
    pub(crate) charges: [Option<u64>; 6],
    /// Corresponding unknown counts, then componentUnknown.
    pub(crate) unknowns: [Option<u64>; 7],
}

const LABELS: usize = 9 + crate::cost_rollup::IDENTITY.len();
const NUMBERS: usize = 12 + 5 + 6 + 7;
const LABEL_MASK: u32 = (1 << LABELS) - 1;
const PROVENANCE: u32 = 1 << LABELS;
const HEADER: usize = 8;
const MIN_ROW: usize = 8 + 4 + 8 + 3 * 4;
const _: () = assert!(LABELS == 23 && 2 * NUMBERS < 64);

/// Both input paths use the same positions. Fixed fields are grouped by
/// physical type so each Arrow column needs only one cast per batch.
struct Row<'a> {
    recorded: i64,
    record_id: &'a str,
    operation_id: Option<&'a str>,
    response_id: Option<&'a str>,
    labels: [Option<&'a str>; LABELS],
    numbers: [Option<u64>; NUMBERS],
    has_provenance: bool,
}

impl<'a> Row<'a> {
    fn metric(self) -> BorrowedMetric<'a> {
        BorrowedMetric {
            observed_at_ms: self.recorded,
            record_id: self.record_id,
            operation_id: self.operation_id,
            response_id: self.response_id,
            event: self.labels[0],
            coverage: self.labels[1],
            phase: self.labels[2],
            activity: self.labels[3],
            classification: self.labels[4],
            work_native_project_id: self.labels[5],
            workstream_id: self.labels[6],
            work_outcome_id: self.labels[7],
            window_class: self.labels[8],
            identity: std::array::from_fn(|i| self.labels[9 + i]),
            input_tokens: self.numbers[0],
            cached_input_tokens: self.numbers[1],
            output_tokens: self.numbers[2],
            reasoning_output_tokens: self.numbers[3],
            provider_total_tokens: self.numbers[4],
            cache_write_input_tokens: self.numbers[5],
            missing_observations: self.numbers[6],
            observation_count: self.numbers[7],
            provider_total_unknowns: self.numbers[8],
            cache_write_unknowns: self.numbers[9],
            missing_observations_sum: self.numbers[10],
            actual_billing_micros: self.numbers[11],
            context: std::array::from_fn(|i| self.numbers[12 + i]),
            has_provenance: self.has_provenance,
            charges: std::array::from_fn(|i| self.numbers[17 + i]),
            unknowns: std::array::from_fn(|i| self.numbers[23 + i]),
        }
    }
}

pub(crate) fn pack(source: &Path, sink: &mut ThreadWriter) -> Result<()> {
    check()?;
    let connection = crate::duckdb_connection::open_maintenance().map_err(query_error)?;
    let path = source
        .to_str()
        .ok_or_else(|| invalid("invalid measurement path"))?;
    let source = format!(
        "SELECT * RENAME (metric_context AS context_size, metric_price AS cost_provenance) \
         FROM read_parquet({})",
        quoted(path)
    );
    let mut thread = String::new();
    let mut block = Block::new();
    arrow::stream(
        &connection,
        &source,
        arrow::Input::OrderedBlocks,
        |id, row| {
            if id != thread.as_str() {
                block.flush(sink, &thread)?;
                id.clone_into(&mut thread);
            }
            if !block.push(&row) {
                block.flush(sink, &thread)?;
                // A new block must encode even the labels shared by previous rows.
                if !block.push(&row) {
                    return Err(invalid("measurement exceeds packed block capacity"));
                }
            }
            Ok(())
        },
    )?;
    block.flush(sink, &thread)
}

struct Block {
    bytes: Vec<u8>,
    previous: [Option<Range<usize>>; LABELS],
    count: u32,
}

impl Block {
    fn new() -> Self {
        Self {
            bytes: vec![0; HEADER],
            previous: std::array::from_fn(|_| None),
            count: 0,
        }
    }

    fn payload(&mut self) -> &[u8] {
        self.bytes[..4].copy_from_slice(&VERSION.to_le_bytes());
        self.bytes[4..HEADER].copy_from_slice(&self.count.to_le_bytes());
        &self.bytes
    }

    fn flush(&mut self, sink: &mut ThreadWriter, thread: &str) -> Result<()> {
        if self.count > 0 {
            sink.append(thread, self.payload())?;
            self.count = 0;
            self.previous.fill(None);
            self.bytes.truncate(HEADER);
        }
        Ok(())
    }

    fn string(&mut self, value: Option<&str>) {
        if let Some(value) = value {
            self.bytes
                .extend_from_slice(&(value.len() as u32).to_le_bytes());
            self.bytes.extend_from_slice(value.as_bytes());
        } else {
            self.bytes.extend_from_slice(&u32::MAX.to_le_bytes());
        }
    }

    // Compute the exact size before writing, so even an oversized source row
    // cannot grow the buffer beyond the outer thread writer's block bound.
    fn push(&mut self, row: &Row<'_>) -> bool {
        let mut size = MIN_ROW
            .saturating_add(row.record_id.len())
            .saturating_add(row.operation_id.map_or(0, str::len))
            .saturating_add(row.response_id.map_or(0, str::len));
        let mut changes = if row.has_provenance { PROVENANCE } else { 0 };
        for (i, label) in row.labels.iter().enumerate() {
            let previous = self.previous[i]
                .as_ref()
                .map(|range| &self.bytes[range.clone()]);
            if previous != label.map(str::as_bytes) {
                changes |= 1 << i;
                size = size
                    .saturating_add(4)
                    .saturating_add(label.map_or(0, str::len));
            }
        }
        // Two bits per counter. Unknown and measured zero have distinct
        // encodings and carry no payload. Small counts use just two bytes.
        let mut widths = 0_u64;
        for (i, value) in row.numbers.iter().enumerate() {
            let (width, bytes): (u64, usize) = match value {
                None => (0, 0),
                Some(0) => (1, 0),
                Some(1..=65535) => (2, 2),
                Some(_) => (3, 8),
            };
            widths |= width << (2 * i);
            size = size.saturating_add(bytes);
        }
        if size > MAX_BLOCK_BYTES - self.bytes.len() {
            return false;
        }
        self.bytes.extend_from_slice(&row.recorded.to_le_bytes());
        self.bytes.extend_from_slice(&changes.to_le_bytes());
        self.bytes.extend_from_slice(&widths.to_le_bytes());
        self.string(Some(row.record_id));
        self.string(row.operation_id);
        self.string(row.response_id);
        let mut changed = changes & LABEL_MASK;
        while changed != 0 {
            let i = changed.trailing_zeros() as usize;
            changed &= changed - 1;
            self.string(row.labels[i]);
            self.previous[i] = row.labels[i].map(|s| self.bytes.len() - s.len()..self.bytes.len());
        }
        for &value in row.numbers.iter().flatten() {
            match value {
                0 => {}
                1..=65535 => self.bytes.extend_from_slice(&(value as u16).to_le_bytes()),
                _ => self.bytes.extend_from_slice(&value.to_le_bytes()),
            }
        }
        self.count += 1;
        true
    }
}

#[inline]
fn take<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = bytes
        .split_first_chunk::<N>()
        .ok_or_else(|| invalid("truncated measurement block"))?;
    *bytes = rest;
    Ok(*value)
}

#[inline]
fn string<'a>(bytes: &mut &'a [u8]) -> Result<Option<&'a str>> {
    let length = u32::from_le_bytes(take(bytes)?);
    if length == u32::MAX {
        return Ok(None);
    }
    let (value, rest) = bytes
        .split_at_checked(length as usize)
        .ok_or_else(|| invalid("truncated measurement string"))?;
    *bytes = rest;
    std::str::from_utf8(value)
        .map(Some)
        .map_err(|_| invalid("invalid measurement label"))
}

/// Decode only a complete, independently framed thread block. Discard the
/// scan on error, including failures reported by the caller's visitor.
pub(crate) fn decode(
    mut bytes: &[u8],
    visit: &mut impl FnMut(BorrowedMetric<'_>) -> Result<()>,
) -> Result<()> {
    if bytes.len() > MAX_BLOCK_BYTES || u32::from_le_bytes(take(&mut bytes)?) != VERSION {
        return Err(invalid("invalid measurement block"));
    }
    let count = u32::from_le_bytes(take(&mut bytes)?) as usize;
    if count == 0 || count > bytes.len() / MIN_ROW {
        return Err(invalid("invalid measurement count"));
    }
    let mut labels = [None; LABELS];
    for index in 0..count {
        if index.is_multiple_of(4096) {
            check()?;
        }
        let recorded = i64::from_le_bytes(take(&mut bytes)?);
        let flags = u32::from_le_bytes(take(&mut bytes)?);
        let mut widths = u64::from_le_bytes(take(&mut bytes)?);
        if flags & !(LABEL_MASK | PROVENANCE) != 0 || widths >> (2 * NUMBERS) != 0 {
            return Err(invalid("invalid measurement flags"));
        }
        let record_id = string(&mut bytes)?.ok_or_else(|| invalid("missing measurement ID"))?;
        let operation_id = string(&mut bytes)?;
        let response_id = string(&mut bytes)?;
        let mut changed = flags & LABEL_MASK;
        while changed != 0 {
            let i = changed.trailing_zeros() as usize;
            changed &= changed - 1;
            labels[i] = string(&mut bytes)?;
        }
        let mut numbers = [None; NUMBERS];
        for value in &mut numbers {
            *value = match widths & 3 {
                0 => None,
                1 => Some(0),
                2 => Some(u64::from(u16::from_le_bytes(take(&mut bytes)?))),
                _ => Some(u64::from_le_bytes(take(&mut bytes)?)),
            };
            widths >>= 2;
        }
        let has_provenance = flags & PROVENANCE != 0;
        if !has_provenance
            && (labels[9..].iter().any(Option::is_some)
                || numbers[17..].iter().any(Option::is_some))
        {
            return Err(invalid("unexpected fields for absent measurement price"));
        }
        visit(
            Row {
                record_id,
                recorded,
                operation_id,
                response_id,
                labels,
                numbers,
                has_provenance,
            }
            .metric(),
        )?;
    }
    if !bytes.is_empty() {
        return Err(invalid("trailing bytes in measurement block"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "report_packed_metrics_tests.rs"]
mod tests;
