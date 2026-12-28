//! Exclude token aliases only when they cannot name a live operation in
//! any partition of the pinned descriptor. The journal is joined separately.
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use super::Descriptor;
use super::Index;
use super::Pin;
use super::Selection;
use super::blocks::read_markers;
use super::prefix::ChatPrefix;
use super::prefix::key;
use super::proof::Ids;
use super::proof::KeyRows;
use super::proof::Proof;
use super::proof::SCAN_BUDGET;
use super::proof::read_tail;
use super::storage::Writer;
use crate::Result;
use crate::id_hash;
use crate::report::ReportProfile;
use crate::review_projection::ReviewPartition;
use crate::review_state::REVIEW_PARTITION_SIZE;

// Up to 16 MiB per immutable filter. Publish even small groups promptly.
const GROUP: usize = 256;
const MIN_FILTER_FILES: usize = 4;
const MIN_FAN_IN: usize = 4;

// A pinned reader can see the next active partition, whole unpublished
// groups and replacements at once. Allow more small files while keeping
// the same aggregate key budget as four full partitions.
const MAX_TAIL_FILES: usize = u16::BITS as usize;
const MAX_TAIL_KEYS: usize = 4 * REVIEW_PARTITION_SIZE as usize;

impl Proof {
    pub(super) fn addresses(&self, root: &Path) -> Option<(Pin, Vec<String>)> {
        if self.filter.source_count > GROUP || !self.valid(Ids::Operation) {
            return None;
        }
        self.filter.pin_sources(root)
    }

    fn cover_addresses(&self, sources: &[impl AsRef<str>], remaining: &mut HashSet<&str>) -> bool {
        // A retired file can only add false positives. Replace the group
        // once most of its inputs are obsolete to bound stale storage.
        if sources
            .iter()
            .filter(|name| remaining.contains(name.as_ref()))
            .count()
            < self.filter.source_count.div_ceil(2)
        {
            return false;
        }
        for name in sources {
            remaining.remove(name.as_ref());
        }
        true
    }

    fn build_operations(
        writer: &mut Writer<'_>,
        group: &[&ReviewPartition],
        deadline: Instant,
    ) -> Option<Self> {
        let keys = group.iter().map(|p| {
            (
                p.operation_index_file.as_str(),
                u64::from(p.operation_count),
            )
        });
        // An address group always fits one file. It has a single marker
        // against which we reconcile replacement partitions.
        let [proof]: [Self; 1] = Self::build_keys(
            writer,
            keys,
            Ids::Operation,
            i64::MIN,
            i64::MAX,
            deadline,
            Ids::Operation.part_rows(),
        )?
        .try_into()
        .ok()?;
        Some(proof)
    }
}

/// Keep at most one group of live inputs from the normal reconciliation.
/// A small append creates its own filter, even when primary runs coalesce.
#[derive(Default)]
pub(super) struct OperationProofPlan {
    pub(super) pending: bool,
    files: HashSet<String>,
    sources: HashSet<String>,
}

impl OperationProofPlan {
    /// Only run after the ordinary generation is durable. Rebuild from
    /// full canonical IDs because the filter pages store only low bits.
    pub(super) fn coalesce(
        self,
        index: &mut Index,
        writer: &mut Writer<'_>,
        partitions: &[ReviewPartition],
        current: u64,
        deadline: Instant,
    ) -> Result<()> {
        if self.files.len() < MIN_FAN_IN || writer.full() || Instant::now() >= deadline {
            return Ok(());
        }
        let group = partitions
            .iter()
            .filter(|p| p.partition != current && self.sources.contains(&p.operation_index_file))
            .collect::<Vec<_>>();
        if group.len() != self.sources.len() {
            return Ok(());
        }
        if let Some(proof) = Proof::build_operations(writer, &group, deadline) {
            index
                .operation_proofs
                .retain(|old| !self.files.contains(&old.filter.file));
            index.operation_proofs.push(proof);
            writer.publish(index)?;
        }
        // A collision, cancellation or partial write leaves the original
        // generation intact. Pinned old groups survive a successful merge.
        writer.sweep(index)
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
    ) -> OperationProofPlan {
        let mut plan = OperationProofPlan::default();
        let mut remaining = partitions
            .iter()
            .map(|p| p.operation_index_file.as_str())
            .collect::<HashSet<_>>();
        self.operation_proofs.retain(|proof| {
            let Some((_pin, sources)) = proof.addresses(writer.root) else {
                return false;
            };
            let before = remaining.len();
            if !proof.cover_addresses(&sources, &mut remaining) {
                return false;
            }
            // Merge only disjoint, fully live groups. Each input must
            // fit a quarter so the minimum fan-in always fits one output.
            if before - remaining.len() == sources.len()
                && sources.len() <= GROUP / MIN_FAN_IN
                && plan.sources.len() + sources.len() <= GROUP
            {
                plan.files.insert(proof.filter.file.clone());
                plan.sources.extend(sources);
            }
            true
        });
        let pending = partitions
            .iter()
            .filter(|p| {
                p.partition != current && remaining.contains(p.operation_index_file.as_str())
            })
            .collect::<Vec<_>>();
        for group in pending.chunks(GROUP) {
            if group.len() < MIN_FILTER_FILES || writer.full() {
                break;
            }
            if started.elapsed() >= budget {
                plan.pending = true;
                break;
            }
            let Some(proof) = Proof::build_operations(writer, group, started + SCAN_BUDGET) else {
                return OperationProofPlan::default();
            };
            self.operation_proofs.push(proof);
        }
        plan
    }
}

struct Group<'a> {
    proof: &'a Proof,
    _pin: Pin,
    partitions: Vec<u64>,
}

pub(crate) struct OperationFilter<'a> {
    root: &'a Path,
    groups: Vec<Group<'a>>,
    // One bit per source, including all files on a full-hash collision.
    tail: HashMap<u64, u16>,
    tail_partitions: Vec<u64>,
}

impl Selection {
    /// Only the decoded checkpoint can use a saved exclusion. Reconcile
    /// every live source and read the complete tail on the current pins.
    pub(crate) fn checkpoint_filter<'a>(
        &'a self,
        root: &'a Path,
        descriptor: &Descriptor,
        thread: &str,
        hashes: Vec<u64>,
    ) -> Option<OperationFilter<'a>> {
        let entry = self.chat_prefixes.get(&key(thread));
        self.operation_filter(root, descriptor)
            .filter(|filter| filter.excludes_all(hashes, entry))
    }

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
        let inventory = descriptor
            .partitions
            .iter()
            .map(|p| (p.operation_index_file.as_str(), p.partition))
            .collect::<HashMap<_, _>>();
        if inventory.len() != descriptor.partitions.len() {
            return None;
        }
        let mut groups = Vec::new();
        // Queue only references into the pinned inventory, never batches of
        // decoded marker strings. Retired addresses still count toward the
        // original group size when reconciling proofs in descriptor order.
        let mut remaining = inventory.keys().copied().collect::<HashSet<_>>();
        let profile = ReportProfile::preparation();
        profile
            .stage("operation_proof_sources", || {
                read_markers(
                    &self.operation_proofs,
                    |proof| {
                        Ok(proof.addresses(root).map(|(pin, sources)| {
                            let live = sources
                                .iter()
                                .filter_map(|name| {
                                    inventory
                                        .get_key_value(name.as_str())
                                        .map(|(&file, _)| file)
                                })
                                .collect::<Vec<_>>();
                            (proof, pin, live)
                        }))
                    },
                    |entry| {
                        if let Some((proof, pin, live)) = entry
                            && proof.cover_addresses(&live, &mut remaining)
                        {
                            groups.push(Group {
                                proof,
                                _pin: pin,
                                partitions: live.into_iter().map(|file| inventory[file]).collect(),
                            });
                        }
                        Ok(())
                    },
                )
            })
            .ok()?;
        if groups.is_empty() || remaining.len() > MAX_TAIL_FILES {
            return None;
        }
        let mut tail = HashMap::new();
        let mut tail_partitions = Vec::new();
        if !remaining.is_empty() {
            // Budget the entire tail before parallel decoders allocate
            // buffers. Each footer and decoded batch must match its count.
            let mut files = Vec::with_capacity(remaining.len());
            let mut ends = Vec::with_capacity(remaining.len());
            let mut count = 0;
            for part in &descriptor.partitions {
                let file = part.operation_index_file.as_str();
                if !remaining.contains(file) {
                    continue;
                }
                let rows = u64::from(part.operation_count);
                if !(1..=REVIEW_PARTITION_SIZE).contains(&rows) {
                    return None;
                }
                count += part.operation_count as usize;
                if count > MAX_TAIL_KEYS {
                    return None;
                }
                files.push((file, KeyRows::Exact(rows)));
                tail_partitions.push(part.partition);
                ends.push(count);
            }
            let mut hashes = Vec::new();
            hashes.try_reserve_exact(count).ok()?;
            profile
                .stage("operation_id_tail", || {
                    read_tail(root, &files, "operation_id", count, &mut hashes)
                })
                .ok()?;
            if hashes.len() != count {
                return None;
            }
            // read_tail emits the exact row counts in descriptor order.
            tail.try_reserve(count).ok()?;
            let mut start = 0;
            for (file, end) in ends.into_iter().enumerate() {
                for &hash in &hashes[start..end] {
                    *tail.entry(hash).or_default() |= 1_u16 << file;
                }
                start = end;
            }
        }
        Some(OperationFilter {
            root,
            groups,
            tail,
            tail_partitions,
        })
    }
}

impl OperationFilter<'_> {
    /// False positives and incomplete reads both require exact resolution.
    /// Stop on the first candidate when only a proof of absence is needed.
    pub(super) fn excludes_all(
        &self,
        mut hashes: Vec<u64>,
        checkpoint: Option<&ChatPrefix>,
    ) -> bool {
        if hashes.iter().any(|hash| self.tail.contains_key(hash)) {
            return false;
        }
        hashes.sort_unstable();
        let result = ReportProfile::preparation().stage("operation_id_proof", || {
            let mut proofs = Vec::new();
            {
                let saved = checkpoint.and_then(|entry| entry.exclusions(&hashes));
                for group in &self.groups {
                    crate::read_cancel::check()?;
                    let proof = group.proof;
                    if saved.as_ref().is_some_and(|matches| matches(proof)) {
                        // As for a verified page-cache hit, reconfirm both
                        // stamps while the original source pin is still held.
                        if proof.filter.pin(self.root).is_none() {
                            return Ok(None);
                        }
                    } else {
                        proofs.push(proof);
                    }
                }
            }
            hashes.dedup();
            Ok(Proof::probe(
                self.root,
                Ids::Operation,
                proofs,
                &hashes,
                |_| None,
            ))
        });
        matches!(result, Ok(Some(())))
    }

    /// False leaves every ID for the canonical lookup. The packed reader
    /// requires a complete probe before attempting its bounded batch.
    pub(crate) fn retain_candidates(&self, ids: &mut Vec<String>) -> bool {
        self.candidate_partitions(ids).is_some()
    }

    /// Keep every hit's live sources, including overlaps and stale groups
    /// that might still contain a second address. A hit never proves an ID.
    pub(crate) fn candidate_partitions(&self, ids: &mut Vec<String>) -> Option<BTreeSet<u64>> {
        let mut hashes = ids.iter().map(|id| id_hash(id)).collect::<Vec<_>>();
        hashes.sort_unstable();
        // A hit retains every original ID with this hash for exact lookup.
        // Only the operation candidate set can share a probe on collision.
        hashes.dedup();
        let mut possible = HashSet::new();
        let mut groups = HashSet::new();
        let proofs = self.groups.iter().map(|group| group.proof);
        let profile = ReportProfile::preparation();
        let result = profile.stage("operation_id_proof", || {
            Ok(Proof::probe_groups(
                self.root,
                Ids::Operation,
                proofs,
                &hashes,
                |group, hash| {
                    groups.insert(group);
                    possible.insert(hash);
                    Some(())
                },
            ))
        });
        if !matches!(result, Ok(Some(()))) {
            // A failed read must leave the entire batch for exact lookup.
            return None;
        }
        let mut files = 0_u16;
        ids.retain(|id| {
            let hash = id_hash(id);
            if let Some(&hits) = self.tail.get(&hash) {
                files |= hits;
                true
            } else {
                possible.contains(&hash)
            }
        });
        let mut partitions = BTreeSet::new();
        for group in groups {
            partitions.extend(&self.groups[group].partitions);
        }
        for (file, &partition) in self.tail_partitions.iter().enumerate() {
            if files & (1_u16 << file) != 0 {
                partitions.insert(partition);
            }
        }
        Some(partitions)
    }
}
