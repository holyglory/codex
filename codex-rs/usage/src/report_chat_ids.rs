//! A checked prefix can share its exact name index across requests. Appended
//! names and all operation, response, and classification data stay private.
//! The parent bounds total text and entry count below u32::MAX.
use std::collections::VecDeque;
use std::hash::BuildHasher;
use std::hash::RandomState;
use std::sync::Arc;
use std::sync::Mutex;

use crate::Result;
use crate::read_cancel::check;
use crate::report_query::checkpoint::MAX_BYTES;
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

// Group large cold restores by the destination slot's high bits. A typical
// region spans 128 KiB. Even a skewed input uses at most 4 MiB of scratch.
const REGION_SLOTS: usize = 1 << 14;
const MAX_REGIONS: usize = 64;
const BUFFER_SLOTS: usize = 8192;
// Below this point a worker is unlikely to amortize its startup cost.
pub(super) const PARALLEL_IDS: usize = 1 << 16;

enum Staging {
    Single,
    Shared,
}

// Bound retained heap per process, independently of the checkpoint file
// budget. Concurrent readers can always bypass a busy index cache.
const MAX_INDEX_BYTES: usize = 192 << 20;
const MAX_INDEXES: usize = 32;
type IndexCache = Mutex<VecDeque<Arc<Index>>>;
static INDEXES: IndexCache = Mutex::new(VecDeque::new());

pub(super) struct Ids {
    prefix: Option<Arc<Index>>,
    tail: Index,
}

struct Index {
    hashes: RandomState,
    slots: Vec<Slot>,
    // Keep the checkpoint representation for exact comparisons in bulk.
    offsets: Vec<[u8; 4]>,
    text: String,
}

impl Index {
    fn with_capacity(expected: usize, text_bytes: usize) -> Self {
        let mut offsets = Vec::with_capacity(expected + 1);
        offsets.push([0; 4]);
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

    fn len(&self) -> u32 {
        (self.offsets.len() - 1) as u32
    }

    fn offset(&self, index: u32) -> usize {
        u32::from_le_bytes(self.offsets[index as usize]) as usize
    }

    fn name(&self, id: u32) -> &str {
        &self.text[self.offset(id)..self.offset(id + 1)]
    }

    // Adjacent probes touch only compact slots. A fingerprint is never
    // sufficient for identity, even when the bucket and hash both match.
    fn probe(&self, hash: u32, matches: impl Fn(u32) -> bool) -> usize {
        let mask = self.slots.len() - 1;
        let mut position = hash as usize & mask;
        loop {
            let slot = self.slots[position];
            if slot.id == EMPTY || (slot.hash == hash && matches(slot.id)) {
                return position;
            }
            position = (position + 1) & mask;
        }
    }

    fn position(&self, value: &str, hash: u32) -> usize {
        self.probe(hash, |id| self.name(id) == value)
    }

    fn get(&self, value: &str) -> Option<u32> {
        let position = self.position(value, self.hashes.hash_one(value) as u32);
        let id = self.slots[position].id;
        (id != EMPTY).then_some(id)
    }

    fn intern(&mut self, value: &str) -> Result<u32> {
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
            self.offsets.push((self.text.len() as u32).to_le_bytes());
            *slot = Slot { hash, id };
        }
        Ok(slot.id)
    }

    fn insert_restored(&mut self, slot: Slot) -> Result<()> {
        // Only equal fingerprints need to revisit the validated text.
        // Probe the entire table, including across region boundaries.
        let position = self.probe(slot.hash, |id| self.name(id) == self.name(slot.id));
        if self.slots[position].id != EMPTY {
            return Err(invalid("duplicate chat prefix ID"));
        }
        self.slots[position] = slot;
        Ok(())
    }

    fn flush(&mut self, pending: &mut Vec<Slot>, check: &impl Fn() -> Result<()>) -> Result<()> {
        for batch in pending.chunks(4096) {
            check()?;
            for &slot in batch {
                self.insert_restored(slot)?;
            }
        }
        pending.clear();
        Ok(())
    }

    fn decode(
        text: &[u8],
        ends: &[[u8; 4]],
        staging: Staging,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Self> {
        check()?;
        let text = std::str::from_utf8(text).map_err(|_| invalid("invalid chat prefix ID text"))?;
        check()?;
        // The size is known. Populate the fixed index without per-name text
        // copies, capacity checks or potential table growth.
        let mut ids = Self::with_capacity(ends.len(), text.len());
        ids.text.push_str(text);
        ids.offsets.extend_from_slice(ends);
        // All sizes are powers of two. Keep small tables on the direct
        // path and bound both the number and the size of pending buffers.
        let mask = ids.slots.len() - 1;
        let width = REGION_SLOTS.max(ids.slots.len() / MAX_REGIONS);
        let regions = ids.slots.len() / width;
        // Two concurrent dictionaries split the original scratch budget.
        // Small tables can still use their usual per-region buffers.
        let slots = if matches!(staging, Staging::Shared) && regions > MAX_REGIONS / 2 {
            BUFFER_SLOTS / 2
        } else {
            BUFFER_SLOTS
        };
        let mut pending = if regions >= 4 {
            (0..regions)
                .map(|_| Vec::with_capacity(slots))
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let mut start = 0;
        for (i, &end) in ends.iter().enumerate() {
            if i.is_multiple_of(4096) {
                check()?;
            }
            let end = u32::from_le_bytes(end) as usize;
            let name = text
                .get(start..end)
                .ok_or_else(|| invalid("invalid chat prefix ID offset"))?;
            let slot = Slot {
                hash: ids.hashes.hash_one(name) as u32,
                id: i as u32,
            };
            if pending.is_empty() {
                ids.insert_restored(slot)?;
            } else {
                let home = slot.hash as usize & mask;
                let buffer = &mut pending[home >> width.trailing_zeros()];
                buffer.push(slot);
                if buffer.len() == slots {
                    ids.flush(buffer, check)?;
                }
            }
            start = end;
        }
        if start != text.len() {
            return Err(invalid("incomplete chat prefix ID text"));
        }
        for buffer in &mut pending {
            ids.flush(buffer, check)?;
        }
        Ok(ids)
    }

    fn allocated(&self) -> usize {
        self.slots.capacity() * size_of::<Slot>()
            + self.offsets.capacity() * size_of::<[u8; 4]>()
            + self.text.capacity()
    }

    fn cached(cache: &IndexCache, text: &[u8], ends: &[[u8; 4]]) -> Result<Option<Arc<Self>>> {
        let same_size = |index: &Arc<Self>| {
            index.text.len() == text.len() && index.offsets.len() == ends.len() + 1
        };
        // Sizes only select a candidate. Compare every byte, including all
        // boundaries, before reusing validation and duplicate detection.
        // The surrounding selection, file checksum, corrections and time
        // bounds are still checked separately for every report.
        if let Ok(mut entries) = cache.try_lock()
            && let Some(i) = entries.iter().position(same_size)
            && entries[i].offsets[1..] == *ends
        {
            let mut equal = true;
            for (a, b) in entries[i]
                .text
                .as_bytes()
                .chunks(1 << 20)
                .zip(text.chunks(1 << 20))
            {
                check()?;
                if a != b {
                    equal = false;
                    break;
                }
            }
            if equal && let Some(index) = entries.remove(i) {
                entries.push_front(Arc::clone(&index));
                return Ok(Some(index));
            }
        }
        Ok(None)
    }

    fn remember(self, cache: &IndexCache) -> Result<Arc<Self>> {
        let index = Arc::new(self);
        check()?;
        if index.allocated() <= MAX_INDEX_BYTES
            && let Ok(mut entries) = cache.try_lock()
        {
            entries.retain(|entry| {
                entry.text.len() != index.text.len() || entry.offsets.len() != index.offsets.len()
            });
            let mut bytes =
                index.allocated() + entries.iter().map(|e| e.allocated()).sum::<usize>();
            while (entries.len() >= MAX_INDEXES || bytes > MAX_INDEX_BYTES)
                && let Some(old) = entries.pop_back()
            {
                bytes -= old.allocated();
            }
            entries.push_front(Arc::clone(&index));
        }
        Ok(index)
    }

    fn load(
        cache: &IndexCache,
        text: &[u8],
        ends: &[[u8; 4]],
        staging: Staging,
    ) -> Result<Arc<Self>> {
        if let Some(index) = Self::cached(cache, text, ends)? {
            return Ok(index);
        }
        Self::decode(text, ends, staging, &check)?.remember(cache)
    }
}

impl Ids {
    pub(super) fn new(expected: usize) -> Self {
        Self {
            prefix: None,
            tail: Index::with_capacity(expected, expected * 48),
        }
    }

    fn locate(&self, id: u32) -> (&Index, u32) {
        if let Some(prefix) = &self.prefix {
            if id < prefix.len() {
                return (prefix, id);
            }
            return (&self.tail, id - prefix.len());
        }
        (&self.tail, id)
    }

    pub(super) fn name(&self, id: u32) -> &str {
        let (index, id) = self.locate(id);
        index.name(id)
    }

    pub(super) fn byte_len(&self, id: u32) -> usize {
        let (index, id) = self.locate(id);
        index.offset(id + 1) - index.offset(id)
    }

    pub(super) fn text_bytes(&self) -> usize {
        self.prefix.as_ref().map_or(0, |p| p.text.len()) + self.tail.text.len()
    }

    pub(super) fn get(&self, value: &str) -> Option<u32> {
        if let Some(prefix) = &self.prefix {
            return prefix
                .get(value)
                .or_else(|| self.tail.get(value).map(|id| id + prefix.len()));
        }
        self.tail.get(value)
    }

    /// Stable insertion position, reused only for an exact match.
    pub(super) fn intern(&mut self, value: &str) -> Result<u32> {
        if let Some(prefix) = &self.prefix {
            if let Some(id) = prefix.get(value) {
                return Ok(id);
            }
            return Ok(prefix.len() + self.tail.intern(value)?);
        }
        self.tail.intern(value)
    }

    pub(super) fn save(&self, out: &mut Vec<u8>) -> Result<()> {
        let Some(prefix) = &self.prefix else {
            put(out, self.tail.text.as_bytes())?;
            return put(out, self.tail.offsets[1..].as_flattened());
        };
        if self.text_bytes() > MAX_BYTES.saturating_sub(out.len()) {
            return Err(invalid("review checkpoint too large"));
        }
        put(
            out,
            &[prefix.text.as_bytes(), self.tail.text.as_bytes()].concat(),
        )?;
        let mut ends = prefix.offsets[1..].to_vec();
        for chunk in self.tail.offsets[1..].chunks(4096) {
            check()?;
            ends.extend(
                chunk
                    .iter()
                    .map(|&end| (u32::from_le_bytes(end) + prefix.text.len() as u32).to_le_bytes()),
            );
        }
        put(out, ends.as_flattened())
    }

    fn encoded<'a>(input: &mut &'a [u8], count: usize) -> Result<(&'a [u8], &'a [[u8; 4]])> {
        let text = take(input)?;
        let (ends, extra) = take(input)?.as_chunks::<4>();
        if !extra.is_empty() || ends.len() != count {
            return Err(invalid("invalid chat prefix ID count"));
        }
        Ok((text, ends))
    }

    fn restored(prefix: Arc<Index>) -> Self {
        Self {
            prefix: Some(prefix),
            tail: Index::with_capacity(/*expected*/ 128, /*text_bytes*/ 8192),
        }
    }

    fn restore(input: &mut &[u8], count: usize, staging: Staging) -> Result<Self> {
        let (text, ends) = Self::encoded(input, count)?;
        Ok(Self::restored(Index::load(&INDEXES, text, ends, staging)?))
    }

    /// Build a large, uncached operation index while the caller restores
    /// response IDs and checks the packed links. Keep cache access on the
    /// caller so the two dictionaries never contend with each other.
    pub(super) fn restore_pair<T>(
        input: &mut &[u8],
        operations: usize,
        responses: usize,
        restore_links: impl FnOnce(Self, usize) -> Result<T>,
    ) -> Result<(Self, T)> {
        let (text, ends) = Self::encoded(input, operations)?;
        let links = |staging| -> Result<T> {
            let result = restore_links(Self::restore(input, responses, staging)?, text.len())?;
            check()?;
            Ok(result)
        };
        if let Some(index) = Index::cached(&INDEXES, text, ends)? {
            return Ok((Self::restored(index), links(Staging::Single)?));
        }
        let cancelled = crate::read_cancel::scoped_check();
        std::thread::scope(|scope| {
            if operations >= PARALLEL_IDS
                && let Ok(worker) = std::thread::Builder::new()
                    .name("usage-review-ids".into())
                    .spawn_scoped(scope, || {
                        Index::decode(text, ends, Staging::Shared, &cancelled)
                    })
            {
                let result = links(Staging::Shared);
                let index = worker
                    .join()
                    .map_err(|_| invalid("chat prefix ID reader failed"))??;
                let result = result?;
                return Ok((Self::restored(index.remember(&INDEXES)?), result));
            }
            // Small inputs and unavailable workers use the same local build.
            let index = Index::decode(text, ends, Staging::Single, &check)?.remember(&INDEXES)?;
            Ok((Self::restored(index), links(Staging::Single)?))
        })
    }
}

#[cfg(test)]
#[path = "report_chat_ids_tests.rs"]
mod tests;
