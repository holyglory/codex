//! Request-local packed operation and response identifiers. The parent
//! bounds total text and entry count below u32::MAX before each insertion.
use std::hash::BuildHasher;
use std::hash::RandomState;

use crate::Result;
use crate::read_cancel::check;
use crate::report_query::checkpoint::put;
use crate::report_query::checkpoint::take;
use crate::review_state::invalid;

const EMPTY: u32 = u32::MAX;

#[derive(Clone, Copy)]
struct Slot {
    hash: u32,
    id: u32,
}

const VACANT: Slot = Slot { hash: 0, id: EMPTY };

pub(super) struct Ids {
    hashes: RandomState,
    slots: Vec<Slot>,
    offsets: Vec<u32>,
    text: String,
    // Restored IDs are immutable and ordered by exact text. Only appended
    // IDs enter the request's randomized table, avoiding a full rehash.
    frozen: Vec<u32>,
}

impl Ids {
    pub(super) fn new(expected: usize) -> Self {
        let mut offsets = Vec::with_capacity(expected + 1);
        offsets.push(0);
        // Keep at least a third of the slots free, even when the journal
        // extends the estimate. A slot never needs a deletion marker.
        let capacity = (expected + expected.div_ceil(2))
            .max(128)
            .next_power_of_two();
        Self {
            hashes: RandomState::new(),
            slots: vec![VACANT; capacity],
            offsets,
            text: String::with_capacity(expected * 48),
            frozen: Vec::new(),
        }
    }

    pub(super) fn name(&self, id: u32) -> &str {
        let id = id as usize;
        &self.text[self.offsets[id] as usize..self.offsets[id + 1] as usize]
    }

    // Adjacent probes touch only compact slots. A fingerprint is never
    // sufficient for identity, even when the bucket and hash both match.
    fn position(&self, value: &str, hash: u32) -> usize {
        let mask = self.slots.len() - 1;
        let mut position = hash as usize & mask;
        loop {
            let slot = self.slots[position];
            if slot.id == EMPTY || (slot.hash == hash && self.name(slot.id) == value) {
                return position;
            }
            position = (position + 1) & mask;
        }
    }

    fn frozen_id(&self, value: &str) -> Option<u32> {
        let index = self
            .frozen
            .binary_search_by(|&id| self.name(id).cmp(value))
            .ok()?;
        Some(self.frozen[index])
    }

    pub(super) fn get(&self, value: &str) -> Option<u32> {
        if !self.frozen.is_empty()
            && let Some(id) = self.frozen_id(value)
        {
            return Some(id);
        }
        let position = self.position(value, self.hashes.hash_one(value) as u32);
        let id = self.slots[position].id;
        (id != EMPTY).then_some(id)
    }

    /// Stable insertion position, reused only for an exact match.
    pub(super) fn intern(&mut self, value: &str) -> Result<u32> {
        if !self.frozen.is_empty()
            && let Some(id) = self.frozen_id(value)
        {
            return Ok(id);
        }
        if self.offsets.len() - self.frozen.len() > self.slots.len() * 2 / 3 {
            // Moving slots keeps all string offsets and assigned IDs intact.
            let capacity = self.slots.len() * 2;
            let mut slots = vec![VACANT; capacity];
            for batch in self.slots.chunks(4096) {
                check()?;
                for &slot in batch {
                    if slot.id == EMPTY {
                        continue;
                    }
                    let mut position = slot.hash as usize & (capacity - 1);
                    while slots[position].id != EMPTY {
                        position = (position + 1) & (capacity - 1);
                    }
                    slots[position] = slot;
                }
            }
            self.slots = slots;
        }
        let hash = self.hashes.hash_one(value) as u32;
        let position = self.position(value, hash);
        let slot = &mut self.slots[position];
        if slot.id == EMPTY {
            let id = (self.offsets.len() - 1) as u32;
            self.text.push_str(value);
            self.offsets.push(self.text.len() as u32);
            *slot = Slot { hash, id };
        }
        Ok(slot.id)
    }

    pub(super) fn save(&self, out: &mut Vec<u8>) -> Result<()> {
        check()?;
        put(out, self.text.as_bytes())?;
        let mut order = (0..(self.offsets.len() - 1) as u32).collect::<Vec<_>>();
        order.sort_unstable_by_key(|&id| self.name(id));
        check()?;
        let mut entries = Vec::with_capacity(8 * order.len());
        for (&end, id) in self.offsets[1..].iter().zip(order) {
            entries.extend_from_slice(&end.to_le_bytes());
            entries.extend_from_slice(&id.to_le_bytes());
        }
        put(out, &entries)
    }

    pub(super) fn restore(input: &mut &[u8], count: usize) -> Result<Self> {
        let text = std::str::from_utf8(take(input)?)
            .map_err(|_| invalid("invalid chat prefix ID text"))?;
        let (entries, extra) = take(input)?.as_chunks::<8>();
        if !extra.is_empty() || entries.len() != count {
            return Err(invalid("invalid chat prefix ID count"));
        }
        let mut ids = Self::new(/*expected*/ 0);
        ids.text.reserve(text.len() + (64 << 10));
        ids.text.push_str(text);
        ids.offsets.reserve(count + 1024);
        ids.frozen.reserve(count);
        let mut start = 0;
        for (i, &[a, b, c, d, e, f, g, h]) in entries.iter().enumerate() {
            if i.is_multiple_of(4096) {
                check()?;
            }
            let end = u32::from_le_bytes([a, b, c, d]);
            let id = u32::from_le_bytes([e, f, g, h]);
            if end < start || !text.is_char_boundary(end as usize) || id as usize >= count {
                return Err(invalid("invalid chat prefix ID entry"));
            }
            ids.offsets.push(end);
            ids.frozen.push(id);
            start = end;
        }
        // Strict ordering of exactly count in-range IDs also proves this
        // is a permutation, with no duplicate or unreachable string.
        if start as usize != text.len() {
            return Err(invalid("incomplete chat prefix ID text"));
        }
        for (i, pair) in ids.frozen.windows(2).enumerate() {
            if i.is_multiple_of(4096) {
                check()?;
            }
            if ids.name(pair[0]) >= ids.name(pair[1]) {
                return Err(invalid("unordered chat prefix IDs"));
            }
        }
        Ok(ids)
    }
}

#[cfg(test)]
#[path = "report_chat_ids_tests.rs"]
mod tests;
