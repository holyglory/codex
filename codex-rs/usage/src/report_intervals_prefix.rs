//! Save exact union durations for the common disjoint tail. Keep the sorted
//! inputs too, since later records may fill gaps or overlap any earlier span.
use super::*;
use crate::report_query::checkpoint::MAX_BYTES;
use crate::report_query::checkpoint::put;
use crate::report_query::checkpoint::put_json;
use crate::report_query::checkpoint::take;
use crate::report_query::checkpoint::take_json;

const WIDE: u32 = 1 << 31;
const SHORT_BYTES: usize = 12;
const WIDE_BYTES: usize = 20;
type Metadata = (
    usize,
    Vec<String>,
    Option<Observations>,
    Vec<(Owner, Membership)>,
    Covered,
);

fn number<const N: usize>(data: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = data
        .split_first_chunk::<N>()
        .ok_or_else(|| invalid("truncated interval prefix span"))?;
    *data = rest;
    Ok(*value)
}

impl IntervalAccumulator<'static> {
    pub(crate) fn save_prefix(&mut self, out: &mut Vec<u8>) -> Result<()> {
        check(self.cancellation)?;
        let available = MAX_BYTES.saturating_sub(out.len());
        if self.spans.len() > available / SHORT_BYTES {
            return Err(invalid("interval prefix exceeds checkpoint capacity"));
        }
        let cancellation = self.cancellation;
        merge(
            &mut self.groups.metrics,
            &mut self.spans,
            self.covered,
            self.owners.len(),
            || check(cancellation),
        )?;
        self.covered = Covered {
            count: self.spans.len(),
            end: self
                .spans
                .iter()
                .map(|span| span.end)
                .max()
                .unwrap_or(i64::MIN),
        };
        // The first Unix timestamp usually needs a full endpoint pair.
        // Reserve once, without ever growing this buffer beyond the budget.
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(available.min(self.spans.len() * WIDE_BYTES))
            .map_err(|_| invalid("cannot allocate interval prefix"))?;
        let mut targets = Vec::new();
        let mut ids = HashMap::new();
        let mut previous = 0i64;
        for batch in self.spans.chunks(4096) {
            check(self.cancellation)?;
            for span in batch {
                let key = (span.owner, span.membership);
                let id = *ids.entry(key).or_insert_with(|| {
                    let id = targets.len() as u32;
                    targets.push(key);
                    id
                });
                if targets.len() > groups::MAX_MEMBERSHIPS {
                    return Err(invalid("too many interval prefix targets"));
                }
                // Delta encoding is independent of the requested time range.
                // Use both full endpoints on a large jump or long operation.
                let delta = span
                    .start
                    .checked_sub(previous)
                    .and_then(|v| i32::try_from(v).ok());
                let short = delta.zip(u32::try_from(span.end.abs_diff(span.start)).ok());
                let size = if short.is_some() {
                    SHORT_BYTES
                } else {
                    WIDE_BYTES
                };
                if size > available - bytes.len() {
                    return Err(invalid("interval prefix exceeds checkpoint capacity"));
                }
                if let Some((delta, duration)) = short {
                    bytes.extend_from_slice(&id.to_le_bytes());
                    bytes.extend_from_slice(&delta.to_le_bytes());
                    bytes.extend_from_slice(&duration.to_le_bytes());
                } else {
                    bytes.extend_from_slice(&(id | WIDE).to_le_bytes());
                    bytes.extend_from_slice(&span.start.to_le_bytes());
                    bytes.extend_from_slice(&span.end.to_le_bytes());
                }
                previous = span.start;
            }
        }
        put_json(
            out,
            &(
                self.consumed,
                self.owners.labels(),
                &self.pending,
                targets,
                self.covered,
            ),
        )?;
        self.groups.save_prefix(out)?;
        put(out, &bytes)
    }

    pub(crate) fn restore_prefix(range: TimeRange, input: &mut &[u8]) -> Result<Self> {
        crate::read_cancel::check()?;
        let (consumed, names, pending, targets, covered): Metadata = take_json(input)?;
        let count = covered.count;
        let owners = Dictionary::from_labels(names)?;
        if count > MAX_SPANS
            || count > consumed
            || targets.len() > count
            || targets.len() > groups::MAX_MEMBERSHIPS
            || targets
                .iter()
                .any(|(owner, _)| matches!(owner, Owner::Agent(id) if *id as usize >= owners.len()))
            || pending
                .as_ref()
                .is_some_and(|row| row.endpoints.is_none_or(|(a, b)| a > b))
        {
            return Err(invalid("invalid interval prefix metadata"));
        }
        let memberships = targets
            .iter()
            .map(|(_, m)| *m)
            .chain(pending.iter().map(|p| p.membership));
        let groups = Groups::restore_prefix(input, memberships)?;
        let mut remaining_reason_bytes = groups::MAX_LABEL_BYTES;
        for row in &groups.metrics {
            if row
                .execution_observations
                .checked_add(row.wait_observations)
                != Some(row.operations)
                || row.wait_unknown > row.wait_observations
                || row.active_unknown > row.execution_observations
                || row.active_unknown != row.elapsed_unknown
                || row.active_ms > row.elapsed_ms.saturating_mul(owners.len() as u64)
                || row.elapsed_ms > groups.metrics[0].elapsed_ms
                || row.active_ms > groups.metrics[0].active_ms
                || row.wait_ms > groups.metrics[0].wait_ms
                || row
                    .unknown_reasons
                    .values()
                    .try_fold(0u64, |sum, &n| sum.checked_add(n))
                    != Some(row.active_unknown + row.wait_unknown)
            {
                return Err(invalid("invalid interval prefix observations"));
            }
            for key in row.unknown_reasons.keys() {
                remaining_reason_bytes = remaining_reason_bytes
                    .checked_sub(key.len())
                    .ok_or_else(|| invalid("interval prefix reasons exceed capacity"))?;
            }
        }
        let mut data = take(input)?;
        if count > data.len() / SHORT_BYTES || data.len() > count * WIDE_BYTES {
            return Err(invalid("invalid interval prefix size"));
        }
        let mut result = Self {
            consumed,
            covered,
            owners,
            pending,
            groups,
            remaining_reason_bytes,
            ..Self::new(range, /*cancellation*/ None)
        };
        // Most restores immediately append a short tail. Reserving only
        // the saved count doubles the span buffer on the very next row.
        result.reserve(count + 4096)?;
        let mut previous = 0i64;
        let mut latest = i64::MIN;
        for index in 0..count {
            if index.is_multiple_of(4096) {
                crate::read_cancel::check()?;
            }
            let tag = u32::from_le_bytes(number(&mut data)?);
            let &(owner, membership) = targets
                .get((tag & !WIDE) as usize)
                .ok_or_else(|| invalid("unknown interval prefix target"))?;
            let (start, end) = if tag & WIDE != 0 {
                (
                    i64::from_le_bytes(number(&mut data)?),
                    i64::from_le_bytes(number(&mut data)?),
                )
            } else {
                let delta = i32::from_le_bytes(number(&mut data)?);
                let duration = u32::from_le_bytes(number(&mut data)?);
                let start = previous
                    .checked_add(i64::from(delta))
                    .ok_or_else(|| invalid("interval prefix start overflow"))?;
                let end = start
                    .checked_add(i64::from(duration))
                    .ok_or_else(|| invalid("interval prefix end overflow"))?;
                (start, end)
            };
            if start >= end
                || start < range.start_ms()
                || end > range.end_ms()
                || (index != 0 && start < previous)
            {
                return Err(invalid("invalid interval prefix bounds"));
            }
            latest = latest.max(end);
            result.spans.push(Span {
                start,
                end,
                owner,
                membership,
            });
            previous = start;
        }
        let width = result
            .spans
            .first()
            .map_or(0, |span| latest.abs_diff(span.start));
        let totals = &result.groups.metrics[0];
        if !data.is_empty()
            || latest != covered.end
            || totals.elapsed_ms > width
            || totals.wait_ms > width
            || (count > 0 && totals.elapsed_ms == 0 && totals.wait_ms == 0)
        {
            return Err(invalid("inconsistent interval prefix coverage"));
        }
        Ok(result)
    }
}

#[cfg(test)]
#[path = "report_intervals_prefix_tests.rs"]
mod tests;
