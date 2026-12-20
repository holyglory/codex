//! Optional per-chat reductions of an exact ordered prefix of immutable
//! timelines and measurements. A miss always leaves the full scan available.
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::collections::HashSet;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::time::Instant;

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

pub(super) const MAX_CHATS: usize = 16;
pub(super) const MAX_BYTES: u64 = 64 << 20;
pub(super) const BUDGET: u64 = 512 << 20;
const RESPONSE_GAP_MS: i64 = 2 * 60 * 60 * 1000;

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct ChatPrefix {
    pub(super) run: Run,
    timelines: usize,
    measurements: usize,
    binding: String,
    checksum: String,
}

fn key(thread: &str) -> String {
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
        let mut file = File::open(root.join("segments").join(&entry.run.file)).ok()?;
        let len = usize::try_from(entry.run.data_bytes()).ok()?;
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(len).ok()?;
        bytes.resize(len, /*value*/ 0);
        let mut checksum = blake3::Hasher::new();
        for chunk in bytes.chunks_mut(1 << 20) {
            crate::read_cancel::check().ok()?;
            file.read_exact(chunk).ok()?;
            checksum.update(chunk);
        }
        if checksum.finalize().to_hex().as_str() != entry.checksum {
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
            for (id, thread, expected) in chats {
                if Instant::now() >= deadline
                    || crate::read_cancel::check().is_err()
                    || writer.full()
                {
                    break;
                }
                if self.chat_prefixes.contains_key(&id) {
                    continue;
                }
                let Some(binding) = binding(&selected, thread, &timelines, &measurements) else {
                    break;
                };
                let Ok(Some(bytes)) = crate::report_query::build_chat_prefix(
                    input,
                    &selected,
                    descriptor,
                    thread,
                    &timelines,
                    &measurements,
                    expected,
                    deadline,
                ) else {
                    continue;
                };
                if Instant::now() >= deadline {
                    break;
                }
                let mut files = [timelines.as_slice(), measurements.as_slice()].concat();
                let run = match writer.write_chat_prefix(&mut files, &bytes) {
                    Ok(Some(run)) => run,
                    Ok(None) => continue,
                    Err(_) => {
                        interrupted = true;
                        break;
                    }
                };
                self.chat_prefixes.insert(
                    id,
                    ChatPrefix {
                        run,
                        timelines: timelines.len(),
                        measurements: measurements.len(),
                        binding,
                        checksum: blake3::hash(&bytes).to_hex().to_string(),
                    },
                );
            }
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
