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
}

impl Ids {
    pub(super) fn new(expected: usize) -> Self {
        Self::with_capacity(expected, expected * 48)
    }

    fn with_capacity(expected: usize, text_bytes: usize) -> Self {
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
            text: String::with_capacity(text_bytes),
        }
    }

    pub(super) fn name(&self, id: u32) -> &str {
        let id = id as usize;
        &self.text[self.offsets[id] as usize..self.offsets[id + 1] as usize]
    }

    pub(super) fn byte_len(&self, id: u32) -> usize {
        let id = id as usize;
        (self.offsets[id + 1] - self.offsets[id]) as usize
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

    pub(super) fn get(&self, value: &str) -> Option<u32> {
        let position = self.position(value, self.hashes.hash_one(value) as u32);
        let id = self.slots[position].id;
        (id != EMPTY).then_some(id)
    }

    /// Stable insertion position, reused only for an exact match.
    pub(super) fn intern(&mut self, value: &str) -> Result<u32> {
        if self.offsets.len() > self.slots.len() * 2 / 3 {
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
        put(out, self.text.as_bytes())?;
        let mut ends = Vec::with_capacity(4 * (self.offsets.len() - 1));
        for batch in self.offsets[1..].chunks(4096) {
            check()?;
            for end in batch {
                ends.extend_from_slice(&end.to_le_bytes());
            }
        }
        put(out, &ends)
    }

    pub(super) fn restore(input: &mut &[u8], count: usize) -> Result<Self> {
        let text = std::str::from_utf8(take(input)?)
            .map_err(|_| invalid("invalid chat prefix ID text"))?;
        let (ends, extra) = take(input)?.as_chunks::<4>();
        if !extra.is_empty() || ends.len() != count {
            return Err(invalid("invalid chat prefix ID count"));
        }
        // Read names in storage order and reuse the exact, randomized lookup
        // table for both restored and appended IDs. Reserve a small tail.
        let mut ids = Self::with_capacity(count + 1024, text.len() + (64 << 10));
        let mut start = 0;
        for (i, &end) in ends.iter().enumerate() {
            if i.is_multiple_of(4096) {
                check()?;
            }
            let end = u32::from_le_bytes(end) as usize;
            let name = text
                .get(start..end)
                .ok_or_else(|| invalid("invalid chat prefix ID offset"))?;
            if ids.intern(name)? as usize != i {
                return Err(invalid("duplicate chat prefix ID"));
            }
            start = end;
        }
        if start != text.len() {
            return Err(invalid("incomplete chat prefix ID text"));
        }
        Ok(ids)
    }
}

#[cfg(test)]
#[path = "report_chat_ids_tests.rs"]
mod tests;
