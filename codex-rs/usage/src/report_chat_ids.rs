//! Request-local packed operation and response identifiers. The parent
//! bounds total text and entry count below u32::MAX before each insertion.
use std::hash::BuildHasher;
use std::hash::RandomState;

use crate::Result;
use crate::read_cancel::check;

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
}

#[cfg(test)]
#[path = "report_chat_ids_tests.rs"]
mod tests;
