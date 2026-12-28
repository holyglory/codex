//! An exclusion is valid for one immutable proof and one saved alias set.
//! It never establishes coverage of a reader's address inventory or tail.
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

use super::super::proof::Ids;
use super::super::proof::Proof;
use super::ChatPrefix;
use super::MAX_CHATS;
use super::storage;
use crate::read_cancel::check;

const MAX_ALIASES: usize = 8192;
const MAX_GROUPS: usize = 16;
const MAX_PROOF_BYTES: u64 = 48 << 20;

impl ChatPrefix {
    // The logical checkpoint checksum and ordered input binding are
    // independent of its storage encoding. Retain no individual alias.
    fn alias_key(&self, hashes: &[u64]) -> Option<String> {
        if !(1..=MAX_ALIASES).contains(&hashes.len()) {
            return None;
        }
        storage::digest(&(
            "chat-alias-exclusion-v1",
            crate::id_index::ID_HASH_VERSION,
            &self.binding,
            &self.checksum,
            self.timelines,
            self.measurements,
            hashes,
        ))
        .ok()
    }

    pub(in crate::review_accelerator) fn exclusions(
        &self,
        hashes: &[u64],
    ) -> Option<impl Fn(&Proof) -> bool> {
        let checks = self.alias_checks.as_ref()?;
        if !(1..=MAX_GROUPS).contains(&checks.len()) {
            return None;
        }
        let key = self.alias_key(hashes)?;
        // Include the complete ordered page directory, hash version, file
        // stamps and source marker digest. A changed group must be probed.
        Some(move |proof: &Proof| {
            storage::digest(&(&key, proof)).is_ok_and(|digest| checks.contains(&digest))
        })
    }
}

/// One batch for the whole optional maintenance pass. Probe the union
/// once per group. A hit (even a collision) certifies nothing in that group.
#[derive(Default)]
pub(super) struct Batch {
    pending: Vec<(String, String)>,
    hashes: Vec<u64>,
}

impl Batch {
    pub(super) fn include(&mut self, id: &str, entry: &mut ChatPrefix, mut hashes: Vec<u64>) {
        if self.pending.len() >= MAX_CHATS || hashes.len() > MAX_ALIASES {
            entry.alias_checks = Some(Vec::new());
            return;
        }
        hashes.sort_unstable();
        if let Some(key) = entry.alias_key(&hashes) {
            self.pending.push((id.to_owned(), key));
            self.hashes.extend(hashes);
        } else {
            entry.alias_checks = Some(Vec::new());
        }
    }

    pub(super) fn finish(
        mut self,
        root: &Path,
        proofs: &[Proof],
        prefixes: &mut BTreeMap<String, ChatPrefix>,
        deadline: Instant,
    ) {
        if self.pending.is_empty() || Instant::now() >= deadline || check().is_err() {
            return;
        }
        // A fresh build may have used its entire allowance before a probe
        // could start. Leave it eligible for one later retained attempt.
        // From here on even failed probes count as a completed attempt.
        for (id, _) in &self.pending {
            if let Some(entry) = prefixes.get_mut(id) {
                entry.alias_checks = Some(Vec::new());
            }
        }
        self.hashes.sort_unstable();
        self.hashes.dedup();
        let mut budget = MAX_PROOF_BYTES;
        for proof in proofs.iter().take(MAX_GROUPS) {
            if Instant::now() >= deadline || check().is_err() {
                break;
            }
            let Some(left) = proof.filter.charge(budget) else {
                continue;
            };
            budget = left;
            let Some((_pin, _sources)) = proof.addresses(root) else {
                continue;
            };
            if Instant::now() >= deadline
                || Proof::probe(root, Ids::Operation, [proof], &self.hashes, |_| None).is_none()
                || proof.filter.pin(root).is_none()
            {
                continue;
            }
            for (id, key) in &self.pending {
                if Instant::now() >= deadline || check().is_err() {
                    return;
                }
                if let Some(checks) = prefixes
                    .get_mut(id)
                    .and_then(|entry| entry.alias_checks.as_mut())
                    && let Ok(digest) = storage::digest(&(key, proof))
                {
                    checks.push(digest);
                }
            }
        }
    }
}
