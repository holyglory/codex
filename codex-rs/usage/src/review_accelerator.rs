//! Regenerable, thread-ordered copies of immutable review facts. The only
//! authority is the reader's pinned projection. A run substitutes for *all*
//! of its original inputs or none, even across a concurrent compaction.
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
#[cfg(unix)]
use std::sync::Mutex;
#[cfg(unix)]
use std::sync::Weak;

use serde::Deserialize;
use serde::Serialize;

use crate::TimeRange;
use crate::UsageFilter;
use crate::metadata_pages::review_fragments;
use crate::review_projection::ReviewContributionFragment as Fragment;
use crate::review_projection::ReviewPartition;
use crate::review_projection::ReviewProjectionDescriptor as Descriptor;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_storage::MAX_PARQUET_FILES;

#[path = "review_accelerator_blocks.rs"]
mod blocks;
pub(crate) use blocks::MAX_BLOCK_BYTES;
pub(crate) use blocks::ThreadWriter;
pub(crate) use blocks::read_ordered;
#[path = "review_accelerator_maintenance.rs"]
mod maintenance;
#[path = "review_accelerator_measurements.rs"]
mod measurements;
#[path = "review_accelerator_observations.rs"]
mod observations;
#[path = "review_accelerator_operations.rs"]
mod operations;
#[path = "review_accelerator_prefix.rs"]
mod prefix;
#[path = "review_accelerator_proof.rs"]
mod proof;
#[path = "review_accelerator_storage.rs"]
mod storage;
#[path = "review_accelerator_timeline.rs"]
mod timeline;
#[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
#[path = "review_accelerator_warm.rs"]
mod warm;

pub(crate) use maintenance::maintain;
#[cfg(all(test, target_os = "linux"))]
pub(crate) use prefix::tests::LivePrefixes;
#[cfg(test)]
pub(crate) use prefix::tests::build_existing_chat_prefixes;
pub(crate) use proof::exact_record_ids;
use storage::Run;
pub(crate) use storage::valid_name as is_clustered_file;
#[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
pub(crate) use warm::prefetch_existing;

#[derive(Clone, Default, Deserialize, Serialize)]
struct Index {
    operations: Vec<Run>,
    contributions: Vec<Run>,
    prefix: Option<Prefix>,
    #[serde(skip_serializing_if = "Option::is_none")]
    proof: Option<proof::Proof>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    operation_proofs: Vec<proof::Proof>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    measurements: BTreeMap<String, Run>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    timelines: BTreeMap<String, Run>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    blocks: BTreeMap<String, Run>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    observation_times: BTreeMap<String, Run>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    chat_prefixes: BTreeMap<String, prefix::ChatPrefix>,
    #[cfg(all(test, target_os = "linux"))]
    #[serde(skip)]
    replay: Option<std::sync::Arc<prefix::tests::Replay>>,
}

/// The exact canonical page commitments at the last completed pass. The
/// unclustered tail is small. A partial build omits this shortcut completely.
#[derive(Clone, Deserialize, Serialize)]
struct Prefix {
    pages: Vec<String>,
    last_rows: usize,
    tail: Vec<Fragment>,
}

impl Prefix {
    /// An append can extend the last content-defined page but cannot change
    /// any preceding bytes. Re-hash that page's old prefix using the very
    /// same encoding as metadata_pages::Writer before accepting new rows.
    fn remaining(&self, root: &Path, pages: &[String]) -> Option<Vec<Fragment>> {
        let (last, stable) = self.pages.split_last()?;
        let mut tail = self.tail.clone();
        let appended = pages.strip_prefix(stable)?;
        let (first, rest) = appended.split_first()?;
        if first == last {
            tail.extend(review_fragments(root, rest).ok()?);
        } else {
            let extended = review_fragments(root, appended).ok()?;
            let old = extended.get(..self.last_rows)?;
            if storage::digest(&old).ok()? != *last {
                return None;
            }
            tail.extend(extended.into_iter().skip(self.last_rows));
        }
        Some(tail)
    }
}

/// Keep this object alive through the last statement that can reopen a
/// derived file. Canonical files are protected by the existing snapshot pin.
#[derive(Default)]
pub(crate) struct Selection {
    pub(crate) operations: Vec<String>,
    pub(crate) contributions: Vec<String>,
    pins: Vec<File>,
    contribution_tail: Option<ContributionTail>,
    operation_proofs: Vec<proof::Proof>,
    measurements: measurements::Inputs,
    timelines: timeline::Inputs,
    blocks: blocks::Inputs,
    observation_times: BTreeMap<String, Run>,
    pub(crate) can_project_count: bool,
    chat_prefixes: BTreeMap<String, prefix::ChatPrefix>,
    #[cfg(all(test, target_os = "linux"))]
    replay: Option<std::sync::Arc<prefix::tests::Replay>>,
    classifications: Option<String>,
    full_contribution_window: bool,
}

/// Keep the entire canonical append together with its proof. The query's
/// file list can omit fragments outside its range and is consumed separately.
struct ContributionTail {
    fragments: Vec<Fragment>,
    base_in_window: bool,
    clipped_runs: Option<usize>,
    proof: Option<proof::Selected>,
}

/// A replacement or retirement invalidates only runs using that input. The
/// compactor can combine disjoint intervals, so subtract exact identities.
fn reconcile<'a>(
    root: &Path,
    runs: &mut Vec<Run>,
    available: impl Iterator<Item = &'a str>,
    pins: &mut Vec<File>,
) -> HashSet<&'a str> {
    let mut remaining = available.collect::<HashSet<_>>();
    runs.retain(|run| {
        let Some((pin, names)) = run.pin_sources(root) else {
            return false;
        };
        if !names.iter().all(|name| remaining.contains(name.as_str())) {
            return false;
        }
        for name in names {
            remaining.remove(name.as_str());
        }
        pins.push(pin);
        true
    });
    remaining
}

/// Late completions still replace operations in recently sealed partitions.
/// Keep the active partition and its two predecessors out of merged history.
/// The descriptor is ordered by partition number, including after retirement.
fn operation_partitions(descriptor: &Descriptor) -> (&[ReviewPartition], &[ReviewPartition]) {
    let current = descriptor.watermark.sequence.saturating_sub(1) / REVIEW_PARTITION_SIZE;
    let first_recent = current.saturating_sub(2);
    let split = descriptor
        .partitions
        .partition_point(|part| part.partition < first_recent);
    descriptor.partitions.split_at(split)
}

impl Index {
    fn uncovered_operations<'a>(
        &mut self,
        root: &Path,
        partitions: &'a [ReviewPartition],
        pins: &mut Vec<File>,
    ) -> HashSet<&'a str> {
        reconcile(
            root,
            &mut self.operations,
            partitions.iter().map(|p| p.file.as_str()),
            pins,
        )
    }

    fn uncovered_contributions(
        &mut self,
        root: &Path,
        fragments: &[Fragment],
        pins: &mut Vec<File>,
    ) -> Vec<Fragment> {
        let remaining = reconcile(
            root,
            &mut self.contributions,
            fragments.iter().map(|f| f.file.as_str()),
            pins,
        );
        fragments
            .iter()
            .filter(|f| remaining.contains(f.file.as_str()))
            .cloned()
            .collect()
    }

    fn paged_tail(
        &self,
        root: &Path,
        pages: &[String],
        pins: &mut Vec<File>,
    ) -> Option<Vec<Fragment>> {
        let tail = self.prefix.as_ref()?.remaining(root, pages)?;
        for run in &self.contributions {
            pins.push(run.pin(root)?);
        }
        Some(tail)
    }

    fn select(
        mut self,
        root: &Path,
        descriptor: &Descriptor,
        pages: &[String],
        range: TimeRange,
        filter: &UsageFilter,
    ) -> Option<Selection> {
        let mut selected = Selection::default();
        let tail = if pages.is_empty() {
            self.uncovered_contributions(
                root,
                &descriptor.contribution_fragments,
                &mut selected.pins,
            )
        } else {
            self.paged_tail(root, pages, &mut selected.pins)?
        };
        selected.finish(root, self, descriptor, tail, range, filter)
    }
}

/// One verified generation per leased review reader. The mutable index can
/// advance during a chat batch. Keep its old immutable inputs, including
/// lazy supplements and ID filters, until the reader releases its snapshot.
pub(crate) struct PinnedIndex {
    index: Index,
    pins: Vec<Arc<File>>,
}

// Each fully indexed input needs a primary, a supplement and a block
// marker. Leave room for proofs and chat prefixes as history grows.
const MAX_PINS: usize = 768;
#[cfg(unix)]
const MAX_SHARED_PINS: usize = 2_048;

impl PinnedIndex {
    fn retain(root: &Path, index: Index) -> Option<Self> {
        let count = index.runs().count();
        if count > MAX_PINS {
            return None;
        }
        // Only live readers own locks. Leave at least half the inherited
        // descriptors for active queries, their independent pins and IPC.
        #[cfg(unix)]
        static LIVE: Mutex<BTreeMap<(u64, u64), Weak<File>>> = Mutex::new(BTreeMap::new());
        #[cfg(unix)]
        let budget = {
            let mut limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            // SAFETY: getrlimit writes the current limits into our stack value.
            if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) } == -1 {
                return None;
            }
            let budget = usize::try_from(limit.rlim_cur / 2)
                .unwrap_or(usize::MAX)
                .min(MAX_SHARED_PINS);
            if count > budget {
                return None;
            }
            LIVE.lock().ok()?.retain(|_, pin| pin.strong_count() != 0);
            budget
        };
        let mut pins = Vec::with_capacity(count);
        for run in index.runs() {
            crate::read_cancel::check().ok()?;
            // Revalidate both stamps and acquire the shared lock first.
            // Coalesce only identical open markers, never a reused path.
            let pin = Arc::new(run.pin(root)?);
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let marker = pin.metadata().ok()?;
                let key = (marker.dev(), marker.ino());
                let mut live = LIVE.lock().ok()?;
                if let Some(existing) = live.get(&key).and_then(Weak::upgrade) {
                    pins.push(existing);
                    continue;
                }
                if live.len() >= budget {
                    return None;
                }
                live.insert(key, Arc::downgrade(&pin));
            }
            pins.push(pin);
        }
        Some(Self { index, pins })
    }
}

impl std::fmt::Debug for PinnedIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedIndex")
            .field("files", &self.pins.len())
            .finish_non_exhaustive()
    }
}

pub(crate) fn for_reader(
    reader: &crate::UsageReader,
    descriptor: &Descriptor,
    pages: &[String],
    range: TimeRange,
    filter: &UsageFilter,
) -> Option<Selection> {
    let root = &reader.root;
    let Some(slot) = reader
        .review_index
        .as_ref()
        .filter(|_| filter.thread_id.is_some() && reader.can_read_metadata_summary(filter))
    else {
        return select_paged(root, descriptor, pages, range, filter);
    };
    if let Some(pinned) = slot.get() {
        // Recompute coverage, stamps, range pruning and lazy pins for each
        // request. Neither the chat nor its end timestamp is part of the index.
        storage::check_directories(root)?;
        return pinned
            .index
            .clone()
            .select(root, descriptor, pages, range, filter)
            .or_else(|| select_paged(root, descriptor, pages, range, filter));
    }
    let index = storage::load(root)?;
    let selected = index
        .clone()
        .select(root, descriptor, pages, range, filter)?;
    // Keep the matching generation for every bounded record count, even
    // when the first window cuts through a run. Re-prune it on each read.
    if (selected.full_contribution_window()
        || selected.bounded_contribution_tail().is_some()
        || selected
            .clipped_contribution_sources(&selected.contributions)
            .is_some())
        && let Some(pinned) = PinnedIndex::retain(root, index)
    {
        // A racing first request can win. Never hold a lock across I/O
        // or turn failure to retain optional inputs into a failed read.
        let _ = slot.set(pinned);
    }
    Some(selected)
}

/// Use exact page commitments to avoid loading all source names on every
/// publication. None instructs the caller to reopen the complete descriptor.
pub(crate) fn select_paged(
    root: &Path,
    descriptor: &Descriptor,
    pages: &[String],
    range: TimeRange,
    filter: &UsageFilter,
) -> Option<Selection> {
    storage::load(root)?.select(root, descriptor, pages, range, filter)
}

pub(crate) fn selection(
    root: &Path,
    descriptor: &Descriptor,
    range: TimeRange,
    filter: &UsageFilter,
) -> Option<Selection> {
    select_paged(root, descriptor, &[], range, filter)
}

impl Selection {
    /// Bounds of all canonical contribution sources, before pruning. The
    /// caller checks completeness, deduplication and the journal separately.
    pub(crate) fn full_contribution_window(&self) -> bool {
        self.full_contribution_window
    }

    /// Only a nonempty clustered base wholly within the window permits
    /// subtracting excluded rows from lifetime totals using the append alone.
    pub(crate) fn bounded_contribution_tail(&self) -> Option<&[Fragment]> {
        let tail = self.contribution_tail.as_ref()?;
        tail.base_in_window.then_some(tail.fragments.as_slice())
    }

    /// The pruned immutable prefix and the bounded canonical append. The
    /// caller takes the query files from this selection before counting.
    pub(crate) fn clipped_contribution_sources<'a>(
        &'a self,
        files: &'a [String],
    ) -> Option<(&'a [String], &'a [Fragment])> {
        let tail = self.contribution_tail.as_ref()?;
        Some((files.get(..tail.clipped_runs?)?, &tail.fragments))
    }

    fn finish(
        mut self,
        root: &Path,
        mut index: Index,
        descriptor: &Descriptor,
        tail: Vec<Fragment>,
        range: TimeRange,
        filter: &UsageFilter,
    ) -> Option<Self> {
        if range.start_ms() >= range.end_ms()
            || filter
                .thread_ids
                .as_ref()
                .is_some_and(std::collections::BTreeSet::is_empty)
        {
            return Some(Self::default());
        }
        let remaining = index.uncovered_operations(root, &descriptor.partitions, &mut self.pins);
        if self.pins.is_empty() {
            return None;
        }
        let runs_in_window = index.contributions.iter().all(|run| {
            range.start_ms() <= run.first && run.first <= run.last && run.last < range.end_ms()
        });
        let base_in_window = runs_in_window && !index.contributions.is_empty();
        self.full_contribution_window = runs_in_window
            && !(index.contributions.is_empty() && tail.is_empty())
            && tail.iter().all(|fragment| {
                range.start_ms() <= fragment.min_observed_at_ms
                    && fragment.min_observed_at_ms <= fragment.max_observed_at_ms
                    && fragment.max_observed_at_ms < range.end_ms()
            });
        // Explicit token links can name an operation in another thread or
        // time range. Their exclusion filters must never be window-pruned.
        self.blocks = blocks::Inputs::new(&mut index);
        self.chat_prefixes = index.chat_prefixes;
        #[cfg(all(test, target_os = "linux"))]
        {
            self.replay = index.replay;
        }
        self.classifications = storage::digest(&descriptor.classification_files).ok();
        self.operation_proofs = index.operation_proofs;
        // Exact dimension and interval predicates are still applied by
        // ReportQuery, including journal replacements and late corrections.
        index.operations.retain(|run| run.overlaps(range));
        self.timelines = timeline::Inputs::new(root, &index.operations, index.timelines);
        self.operations = index.operations.into_iter().map(|run| run.file).collect();
        self.operations.extend(
            descriptor
                .partitions
                .iter()
                .filter(|p| remaining.contains(p.file.as_str()) && p.bounds.overlaps(range))
                .map(|p| p.file.clone()),
        );
        index.contributions.retain(|run| run.overlaps(range));
        // Timestamp blocks have their own file and byte bounds. The row
        // and byte budget below applies only to binding primary Parquet.
        const MAX_COUNT_ROWS: u64 = 4 << 20;
        const MAX_COUNT_BYTES: u64 = 128 << 20;
        let clipped =
            !runs_in_window && (1..=MAX_PARQUET_FILES).contains(&index.contributions.len());
        if clipped && filter.thread_id.is_some() {
            self.observation_times =
                observations::select(&index.contributions, index.observation_times);
        }
        self.can_project_count = clipped
            && index
                .contributions
                .iter()
                .try_fold((MAX_COUNT_ROWS, MAX_COUNT_BYTES), |(rows, bytes), run| {
                    Some((
                        rows.checked_sub(run.rows)?,
                        bytes.checked_sub(run.data_bytes())?,
                    ))
                })
                .is_some();
        let clipped_runs = (self.can_project_count || !self.observation_times.is_empty())
            .then_some(index.contributions.len());
        self.measurements =
            measurements::Inputs::new(root, &index.contributions, index.measurements);
        self.contributions = index
            .contributions
            .into_iter()
            .map(|run| run.file)
            .collect();
        if tail.len() > MAX_PARQUET_FILES {
            // Recover existing validated compactions for the unbuilt suffix.
            // Never reopen hundreds of thousands of fragments unnecessarily.
            if let Some(files) = crate::review_compaction::select_fragments(root, &tail, range) {
                self.contributions
                    .extend(files.into_iter().map(|(file, _)| file));
                return Some(self);
            }
        }
        self.contributions.extend(
            tail.iter()
                .filter(|f| {
                    f.min_observed_at_ms < range.end_ms()
                        && f.max_observed_at_ms >= range.start_ms()
                })
                .map(|f| f.file.clone()),
        );
        if tail.len() <= MAX_PARQUET_FILES
            && tail
                .iter()
                .all(|f| f.min_observed_at_ms <= f.max_observed_at_ms)
        {
            self.contribution_tail = Some(ContributionTail {
                proof: index.proof.and_then(|proof| proof.select(root, &tail)),
                fragments: tail,
                base_in_window,
                clipped_runs,
            });
        }
        Some(self)
    }
}

#[cfg(test)]
#[path = "review_accelerator_tests.rs"]
mod tests;
