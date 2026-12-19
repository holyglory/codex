//! Exclude token aliases only when they cannot name a live operation in
//! any partition of the pinned descriptor. The journal is joined separately.
use std::collections::HashSet;
use std::fs::File;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use super::Descriptor;
use super::Index;
use super::Selection;
use super::blocks::read_ordered;
use super::proof::Proof;
use super::proof::read_keys;
use super::storage::Writer;
use crate::id_hash;
use crate::review_projection::ReviewPartition;

// Up to 16 MiB per immutable filter. The active partition keeps changing:
// read its narrow key column directly, together with a few new partitions.
const GROUP: usize = 256;
const MAX_TAIL: usize = 4;

impl Proof {
    fn addresses(&self, root: &Path) -> Option<(File, Vec<String>)> {
        if !self.covers(i64::MAX) {
            return None;
        }
        let pin = self.filter.pin(root)?;
        let sources = self.filter.sources(root).ok()?;
        Some((pin, sources))
    }

    fn cover_addresses(sources: &[String], remaining: &mut HashSet<&str>) -> bool {
        // A retired file can only add false positives. Replace the group
        // once most of its inputs are obsolete to bound stale storage.
        if sources
            .iter()
            .filter(|name| remaining.contains(name.as_str()))
            .count()
            < sources.len().div_ceil(2)
        {
            return false;
        }
        for name in sources {
            remaining.remove(name.as_str());
        }
        true
    }
}

impl Index {
    pub(super) fn refresh_operation_proofs(
        &mut self,
        writer: &mut Writer<'_>,
        partitions: &[ReviewPartition],
        current: u64,
        started: Instant,
        budget: Duration,
    ) -> bool {
        let mut remaining = partitions
            .iter()
            .map(|p| p.operation_index_file.as_str())
            .collect::<HashSet<_>>();
        self.operation_proofs.retain(|proof| {
            proof
                .addresses(writer.root)
                .is_some_and(|(_pin, sources)| Proof::cover_addresses(&sources, &mut remaining))
        });
        let pending = partitions
            .iter()
            .filter(|p| {
                p.partition != current && remaining.contains(p.operation_index_file.as_str())
            })
            .collect::<Vec<_>>();
        for group in pending.chunks(GROUP) {
            if group.len() < MAX_TAIL || writer.full() {
                break;
            }
            if started.elapsed() >= budget {
                return true;
            }
            let keys = group.iter().map(|p| {
                (
                    p.operation_index_file.as_str(),
                    u64::from(p.operation_count),
                )
            });
            let Some(proof) =
                Proof::build_keys(writer, keys, "operation_id", i64::MIN, i64::MAX, started)
            else {
                break;
            };
            self.operation_proofs.push(proof);
        }
        false
    }
}

pub(crate) struct OperationFilter<'a> {
    root: &'a Path,
    groups: Vec<(&'a Proof, File)>,
    tail: HashSet<u64>,
}

impl Selection {
    pub(crate) fn operation_filter<'a>(
        &'a self,
        root: &'a Path,
        descriptor: &Descriptor,
    ) -> Option<OperationFilter<'a>> {
        if descriptor.complete_from_sequence != 1 || self.operation_proofs.is_empty() {
            return None;
        }
        // Reconcile against the reader's entire canonical address inventory.
        // Replacements and new publications have independent file names.
        let mut remaining = descriptor
            .partitions
            .iter()
            .map(|p| p.operation_index_file.as_str())
            .collect::<HashSet<_>>();
        if remaining.len() != descriptor.partitions.len() {
            return None;
        }
        let mut groups = Vec::new();
        // Overlap the independent marker opens. Reconcile replacements and
        // retired addresses in the same order as the pinned descriptor.
        let proofs = self.operation_proofs.iter().collect::<Vec<_>>();
        read_ordered(
            &proofs,
            |&proof, emit| emit((proof, proof.addresses(root))),
            |(proof, entry)| {
                if let Some((pin, sources)) = entry
                    && Proof::cover_addresses(&sources, &mut remaining)
                {
                    groups.push((proof, pin));
                }
                Ok(())
            },
        )
        .ok()?;
        if groups.is_empty() || remaining.len() > MAX_TAIL {
            return None;
        }
        let started = Instant::now();
        let mut hashes = Vec::new();
        for part in &descriptor.partitions {
            if remaining.contains(part.operation_index_file.as_str()) {
                read_keys(
                    root,
                    &part.operation_index_file,
                    u64::from(part.operation_count),
                    "operation_id",
                    started,
                    &mut hashes,
                )?;
            }
        }
        Some(OperationFilter {
            root,
            groups,
            tail: hashes.into_iter().collect(),
        })
    }
}

impl OperationFilter<'_> {
    pub(crate) fn retain_candidates(&self, ids: &mut Vec<String>) {
        let mut hashes = ids.iter().map(|id| id_hash(id)).collect::<Vec<_>>();
        hashes.sort_unstable();
        let mut possible = HashSet::new();
        let proofs = self.groups.iter().map(|(proof, _pin)| *proof);
        if Proof::probe(self.root, proofs, &hashes, |hash| {
            possible.insert(hash);
            Some(())
        })
        .is_none()
        {
            // A failed read must leave the entire batch for exact lookup.
            return;
        }
        ids.retain(|id| {
            let hash = id_hash(id);
            self.tail.contains(&hash) || possible.contains(&hash)
        });
    }
}
