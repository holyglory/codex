//! Request-local packed operation and response identifiers. The parent
//! bounds total text and entry count below u32::MAX before each insertion.
use std::hash::BuildHasher;
use std::hash::RandomState;

const EMPTY: u32 = u32::MAX;

struct Key {
    start: u32,
    end: u32,
    hash: u32,
    next: u32,
}

pub(super) struct Ids {
    hashes: RandomState,
    heads: Vec<u32>,
    keys: Vec<Key>,
    text: String,
}

impl Ids {
    pub(super) fn new(expected: usize) -> Self {
        Self {
            hashes: RandomState::new(),
            heads: vec![EMPTY; expected.max(64).next_power_of_two()],
            keys: Vec::with_capacity(expected),
            text: String::with_capacity(expected * 48),
        }
    }

    pub(super) fn name(&self, id: u32) -> &str {
        let key = &self.keys[id as usize];
        &self.text[key.start as usize..key.end as usize]
    }

    fn find(&self, value: &str, hash: u32) -> Option<u32> {
        let mut id = self.heads[hash as usize & (self.heads.len() - 1)];
        while id != EMPTY {
            let key = &self.keys[id as usize];
            // Even equal fingerprints require comparing the entire key.
            if key.hash == hash && self.name(id) == value {
                return Some(id);
            }
            id = key.next;
        }
        None
    }

    pub(super) fn get(&self, value: &str) -> Option<u32> {
        self.find(value, self.hashes.hash_one(value) as u32)
    }

    /// Stable insertion position, reused only for an exact match.
    pub(super) fn intern(&mut self, value: &str) -> u32 {
        let hash = self.hashes.hash_one(value) as u32;
        if let Some(id) = self.find(value, hash) {
            return id;
        }
        if self.keys.len() == self.heads.len() {
            // The count hint can omit journal rows. Grow the bucket array
            // without rehashing or copying the underlying strings.
            let buckets = self.heads.len() * 2;
            self.heads = vec![EMPTY; buckets];
            for (id, key) in self.keys.iter_mut().enumerate() {
                let head = &mut self.heads[key.hash as usize & (buckets - 1)];
                key.next = *head;
                *head = id as u32;
            }
        }
        let id = self.keys.len() as u32;
        let start = self.text.len() as u32;
        self.text.push_str(value);
        let bucket = hash as usize & (self.heads.len() - 1);
        self.keys.push(Key {
            start,
            end: self.text.len() as u32,
            hash,
            next: self.heads[bucket],
        });
        self.heads[bucket] = id;
        id
    }
}
