//! Optional per-chat reductions of an exact ordered prefix of immutable
//! timelines and measurements. A miss always leaves the full scan available.
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::collections::HashSet;
use std::fs::File;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::Path;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use serde::Deserialize;
use serde::Serialize;

use super::Descriptor;
use super::Index;
use super::Run;
use super::Selection;
use super::maintenance::Family;
use super::storage;
use super::storage::Writer;
use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageManifest;

#[path = "review_accelerator_prefix_aliases.rs"]
mod aliases;

pub(super) const MAX_CHATS: usize = 16;
pub(super) const MAX_BYTES: u64 = 64 << 20;
pub(super) const BUDGET: u64 = 512 << 20;
const RESPONSE_GAP_MS: i64 = 2 * 60 * 60 * 1000;
// Rebuild a retained prefix only after this many additional stable source
// files are available. A fixed interval prevents one-file rewrites while
// still allowing either source family to advance independently.
const ADVANCE_MIN_FILES: usize = 8;
const ADVANCE_RETRY_MS: u64 = 30 * 1000;
const ADVANCE_MAX_BACKOFF_MS: u64 = 5 * 60 * 1000;

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct ChatPrefix {
    pub(super) run: Run,
    timelines: usize,
    measurements: usize,
    binding: String,
    checksum: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) alias_checks: Option<Vec<String>>,
    // A failed expansion is remembered against the exact stable input
    // binding. This bounds retries when the candidate cannot be completed
    // under the output or time budget while leaving the old payload usable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retry: Option<Retry>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Retry {
    binding: String,
    after_ms: u64,
    backoff_ms: u64,
}

pub(super) fn key(thread: &str) -> String {
    blake3::hash(thread.as_bytes()).to_hex().to_string()
}

// The storage marker sorts source names. Bind the two ordered lists
// separately, together with the actual packed inputs and their stamps.
// Bump only this version when the serialized reduction changes.
fn binding(
    selected: &Selection,
    thread: &str,
    timelines: &[String],
    measurements: &[String],
) -> Option<String> {
    storage::digest(&(
        "chat-prefix-v2",
        thread,
        selected.classifications.as_deref()?,
        timelines,
        measurements,
        selected.blocks.identities(timelines)?,
        selected.blocks.identities(measurements)?,
    ))
    .ok()
}

fn now_ms() -> Option<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_millis()
        .try_into()
        .ok()
}

impl Retry {
    fn deferred(&self, binding: &str, now: Option<u64>) -> bool {
        self.binding == binding
            && now.is_some_and(|now| {
                now < self.after_ms && self.after_ms <= now.saturating_add(ADVANCE_MAX_BACKOFF_MS)
            })
    }
}

impl ChatPrefix {
    fn matches(
        &self,
        selected: &Selection,
        thread: &str,
        timelines: &[String],
        measurements: &[String],
    ) -> bool {
        self.timelines > 0
            && self.measurements > 0
            && self.timelines <= timelines.len()
            && self.measurements <= measurements.len()
            && binding(
                selected,
                thread,
                &timelines[..self.timelines],
                &measurements[..self.measurements],
            )
            .is_some_and(|digest| digest == self.binding)
    }
}

impl Selection {
    /// Only a hint for bounded speculative reads. The payload, pins,
    /// classifications and time bounds must still pass the full restore.
    pub(crate) fn prefix_hint(
        &self,
        thread: &str,
        timelines: &[String],
        measurements: &[String],
    ) -> Option<(usize, usize)> {
        let entry = self.chat_prefixes.get(&key(thread))?;
        entry
            .matches(self, thread, timelines, measurements)
            .then_some((entry.timelines, entry.measurements))
    }

    /// The caller obtained the two typed lists from this selection. Renew
    /// all packed-file pins before accepting a reduction in their place.
    pub(crate) fn chat_prefix(
        &self,
        root: &Path,
        thread: &str,
        timelines: &[String],
        measurements: &[String],
    ) -> Option<(usize, usize, Vec<u8>)> {
        let entry = self.chat_prefixes.get(&key(thread))?;
        if !entry.matches(self, thread, timelines, measurements) {
            return None;
        }
        let mut files = [
            &timelines[..entry.timelines],
            &measurements[..entry.measurements],
        ]
        .concat();
        let _blocks = self.blocks(root, thread, &files)?;
        #[cfg(all(test, target_os = "linux"))]
        let root = self
            .replay
            .as_ref()
            .map_or(root, |replay| replay.directory.path());
        let (_pin, sources) = entry.run.pin_sources(root)?;
        files.sort_unstable();
        if sources != files || entry.run.data_bytes() > MAX_BYTES {
            return None;
        }
        // A cold payload can span tens of MiB. Keep several independent
        // ranges in flight while hashing in file order. Reuse the same
        // bounded readers and cancellation checks as the block scan.
        const CHUNK: usize = 1 << 20;
        let path = root.join("segments").join(&entry.run.file);
        let len = usize::try_from(entry.run.data_bytes()).ok()?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(len).ok()?;
        let mut checksum = blake3::Hasher::new();
        let offsets = (0..len).step_by(CHUNK).collect::<Vec<_>>();
        super::read_ordered(
            &offsets,
            |&offset, emit| {
                let mut file = File::open(&path)?;
                file.seek(SeekFrom::Start(offset as u64))?;
                let mut chunk = vec![0; CHUNK.min(len - offset)];
                file.read_exact(&mut chunk)?;
                emit(chunk)
            },
            |chunk| {
                checksum.update(&chunk);
                bytes.extend_from_slice(&chunk);
                Ok(())
            },
        )
        .ok()?;
        if bytes.len() != len || checksum.finalize().to_hex().as_str() != entry.checksum {
            return None;
        }
        #[cfg(all(test, target_os = "linux"))]
        if let Some(replay) = &self.replay {
            replay
                .verified
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Some((entry.timelines, entry.measurements, bytes))
    }
}

struct Inputs {
    selected: Selection,
    timelines: Vec<String>,
    measurements: Vec<String>,
}

impl Inputs {
    fn prepare(
        root: &Path,
        index: &Index,
        descriptor: &Descriptor,
        pages: &[String],
    ) -> Option<Self> {
        if index.runs().count() > super::MAX_PINS {
            return None;
        }
        let selected = index.clone().select(
            root,
            descriptor,
            pages,
            TimeRange::all(),
            &UsageFilter::default(),
        )?;
        if !selected
            .contributions
            .iter()
            .take(index.contributions.len())
            .eq(index.contributions.iter().map(|run| &run.file))
        {
            return None;
        }
        // Reconciliation drops a whole run on one replacement and puts
        // current canonical inputs at the end. Stop at the first gap, even
        // if later runs still match. A previous generation can also have
        // a still-valid merge covering an operation about to change.
        let (_, recent) = super::operation_partitions(descriptor);
        let mut leading = Vec::new();
        for (run, file) in index.operations.iter().zip(&selected.operations) {
            if &run.file != file {
                break;
            }
            let sources = run.sources(root).ok()?;
            if recent
                .iter()
                .any(|part| sources.binary_search(&part.file).is_ok())
            {
                break;
            }
            leading.push(sources);
        }
        if leading.is_empty() {
            return None;
        }
        // Leave trailing coalescing candidates to the live scan.
        let stable = |runs: &[Run], family| {
            runs.iter()
                .rposition(|run| !run.small(family))
                .map_or(runs.len(), |last| last + 1)
        };
        let operations = stable(&index.operations[..leading.len()], Family::Operations);
        let mut metrics = stable(&index.contributions, Family::Contributions);
        // Account for every partition outside the exact prefix, including
        // replacements, unaffected peers of a discarded run, and valid runs
        // after a gap. Even an unknown group start can have known endpoints.
        let covered = leading
            .into_iter()
            .take(operations)
            .flatten()
            .collect::<HashSet<_>>();
        let earliest = descriptor
            .partitions
            .iter()
            .filter(|partition| !covered.contains(&partition.file))
            .filter_map(|partition| partition.bounds.min_started_at_ms)
            .min();
        if let Some(start) = earliest {
            let cutoff = start.saturating_sub(RESPONSE_GAP_MS);
            metrics = index.contributions[..metrics]
                .iter()
                .take_while(|run| run.last < cutoff)
                .count();
        }
        let timelines = selected.timeline_files(selected.operations.get(..operations)?)?;
        let measurements = selected.measurement_files(selected.contributions.get(..metrics)?)?;
        Some(Self {
            selected,
            timelines,
            measurements,
        })
    }
}

impl Index {
    /// Run only after publishing the ordinary index. A failure here can
    /// neither undo that publication nor leave an untracked partial output.
    pub(super) fn refresh_chat_prefixes(
        &mut self,
        writer: &mut Writer<'_>,
        manifest: &UsageManifest,
        descriptor: &Descriptor,
        pages: &[String],
        deadline: Instant,
    ) -> Result<()> {
        // Optional prefixes must not displace a reader's ability to pin
        // the complete ordinary index between consecutive requests.
        let ordinary = self.runs().count() - self.chat_prefixes.len();
        let capacity = MAX_CHATS.min(super::MAX_PINS.saturating_sub(ordinary));
        let mut largest = BinaryHeap::with_capacity(capacity + 1);
        let counts = manifest.review_counts.iter().filter_map(|(name, counts)| {
            let thread = name.strip_prefix("thread:")?;
            let records = manifest
                .thread_totals
                .get(thread)
                .map_or(0, |row| row.records);
            Some((counts.operations, records, thread))
        });
        let other = manifest.thread_totals.iter().filter_map(|(thread, row)| {
            (row.records >= 200_000
                && !manifest
                    .review_counts
                    .contains_key(&format!("thread:{thread}")))
            .then_some((0, row.records, thread.as_str()))
        });
        for (operations, records, thread) in counts.chain(other) {
            if Instant::now() >= deadline {
                return Ok(());
            }
            if operations > 60_000 || records >= 200_000 {
                largest.push(Reverse((operations, records, thread)));
                if largest.len() > capacity {
                    largest.pop();
                }
            }
        }
        if largest.is_empty() && self.chat_prefixes.is_empty() {
            return Ok(());
        }
        let before = storage::digest(&self.chat_prefixes)?;
        let mut interrupted = false;
        let input = writer.root;
        #[cfg(all(test, target_os = "linux"))]
        let input = self
            .replay
            .as_ref()
            .map_or(input, |replay| replay.source.as_path());
        let chats = largest
            .into_sorted_vec()
            .into_iter()
            .map(|Reverse((operations, _, thread))| (key(thread), thread, operations))
            .collect::<Vec<_>>();
        let available = !writer.full() && !chats.is_empty();
        let inputs = if available {
            Inputs::prepare(input, self, descriptor, pages)
        } else {
            None
        };
        // A transient preparation miss need not evict prior payloads.
        // Readers still require the ordered binding and verified blocks
        // from their own reconciled snapshot before opening a payload.
        self.chat_prefixes.retain(|id, entry| {
            available
                && chats.iter().any(|(hash, thread, _)| {
                    hash == id
                        && inputs.as_ref().is_none_or(|inputs| {
                            entry.matches(
                                &inputs.selected,
                                thread,
                                &inputs.timelines,
                                &inputs.measurements,
                            )
                        })
                        && entry.run.pin(writer.root).is_some()
                })
        });
        if let Some(inputs) = inputs {
            let Inputs {
                selected,
                timelines,
                measurements,
            } = inputs;
            let mut aliases = aliases::Batch::default();
            let mut retained_aliases = None;
            for (id, thread, expected) in chats {
                if Instant::now() >= deadline
                    || crate::read_cancel::check().is_err()
                    || writer.full()
                {
                    break;
                }
                let retained = self.chat_prefixes.get(&id);
                if let Some(entry) = retained
                    && timelines
                        .len()
                        .saturating_sub(entry.timelines)
                        .saturating_add(measurements.len().saturating_sub(entry.measurements))
                        < ADVANCE_MIN_FILES
                {
                    if entry.alias_checks.is_none() && retained_aliases.is_none() {
                        retained_aliases = Some((id, thread));
                    }
                    continue;
                }
                let Some(binding) = binding(&selected, thread, &timelines, &measurements) else {
                    break;
                };
                if retained
                    .and_then(|entry| entry.retry.as_ref())
                    .is_some_and(|retry| retry.deferred(&binding, now_ms()))
                {
                    continue;
                }
                let result = crate::report_query::build_chat_prefix(
                    input,
                    &selected,
                    descriptor,
                    thread,
                    &timelines,
                    &measurements,
                    expected,
                    deadline,
                );
                if let Ok(Some(built)) = result
                    && Instant::now() < deadline
                {
                    let mut files = [timelines.as_slice(), measurements.as_slice()].concat();
                    // Charge the replacement alongside all retained and reader-pinned
                    // runs. Only replace the binding once the new run is complete.
                    match writer.write_chat_prefix(&mut files, &built.bytes) {
                        Ok(Some(run)) => {
                            let mut entry = ChatPrefix {
                                run,
                                timelines: timelines.len(),
                                measurements: measurements.len(),
                                binding,
                                checksum: blake3::hash(&built.bytes).to_hex().to_string(),
                                alias_checks: None,
                                retry: None,
                            };
                            aliases.include(&id, &mut entry, built.aliases);
                            self.chat_prefixes.insert(id, entry);
                            continue;
                        }
                        Ok(None) => {}
                        Err(_) => interrupted = true,
                    }
                }
                if let Some(entry) = self.chat_prefixes.get_mut(&id)
                    && let Some(now) = now_ms()
                {
                    let backoff_ms = entry
                        .retry
                        .as_ref()
                        .filter(|retry| retry.binding == binding)
                        .map_or(ADVANCE_RETRY_MS, |retry| retry.backoff_ms.saturating_mul(2))
                        .clamp(ADVANCE_RETRY_MS, ADVANCE_MAX_BACKOFF_MS);
                    entry.retry = Some(Retry {
                        binding,
                        after_ms: now.saturating_add(backoff_ms),
                        backoff_ms,
                    });
                }
                if interrupted {
                    break;
                }
            }
            // Spend spare time on at most one retained payload. Never
            // rewrite it, advance its binding, or request an extra pass.
            if !interrupted
                && !writer.full()
                && Instant::now() < deadline
                && crate::read_cancel::check().is_ok()
                && let Some((id, thread)) = retained_aliases
                && let Some(entry) = self.chat_prefixes.get_mut(&id)
            {
                // Remember the attempt even if the payload fails validation
                // or uses up the remaining time before probing its aliases.
                entry.alias_checks = Some(Vec::new());
                let hashes = selected
                    .chat_prefix(input, thread, &timelines, &measurements)
                    .filter(|_| Instant::now() < deadline)
                    .and_then(|(_, _, bytes)| {
                        crate::report_query::checkpoint_aliases(input, descriptor, thread, &bytes)
                            .ok()
                            .flatten()
                    })
                    .unwrap_or_default();
                aliases.include(&id, entry, hashes);
            }
            aliases.finish(
                input,
                &selected.operation_proofs,
                &mut self.chat_prefixes,
                deadline,
            );
        }
        let changed = storage::digest(&self.chat_prefixes)? != before;
        if changed {
            writer.publish(self)?;
        }
        if changed || interrupted {
            writer.sweep(self)?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "review_accelerator_prefix_tests.rs"]
pub(crate) mod tests;
