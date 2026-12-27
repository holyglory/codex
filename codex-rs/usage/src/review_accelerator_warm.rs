//! Best-effort page-cache hints for the immutable files shared by many
//! historical reads. Never scan chat payloads or depend on cache residency.
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BinaryHeap;
use std::collections::HashSet;
use std::fs::File;
use std::fs::Metadata;
use std::num::NonZeroU64;
use std::ops::Range;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use rustix::fs::Advice;
use rustix::fs::fadvise;

use super::Index;
use super::Run;
use super::blocks;
use super::proof::Proof;
use crate::UsageTotals;
use crate::review_state::invalid;

const TIME_LIMIT: Duration = Duration::from_millis(/*millis*/ 2500);
const MAX_FILES_PER_KIND: usize = 256;
const MAX_CHATS: usize = 16;
const HINT_BUDGET: u64 = 256 << 20;
const FILTER_BUDGET: u64 = 128 << 20;
const CHAT_HINT_TIME: Duration = Duration::from_millis(/*millis*/ 8);
const CHAT_OPERATION_BUDGET: u64 = 48 << 20;
const MAX_CHAT_OPERATION_FILES: usize = 16;
const SUFFIX_BUDGET: u64 = 32 << 20;
const MAX_SUFFIX_PARTITIONS: usize = 6;
const DIRECTORY_BUDGET: u64 = 8 << 20;
const DIRECTORY_READ_BUDGET: u64 = 8 << 20;
const MARKER_BYTES: u64 = 4 << 10;
const CHUNK_BYTES: u64 = 128 << 10;

fn same_file(before: &Metadata, after: &Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if before.dev() != after.dev() || before.ino() != after.ino() {
            return false;
        }
    }
    before.len() == after.len() && before.modified().ok() == after.modified().ok()
}

/// Hint from the last successful publication while the startup worker has
/// recent activity metadata. Never wait for new publication or run a review.
pub(crate) fn prefetch_existing(root: &Path, totals: &BTreeMap<String, UsageTotals>) {
    let deadline = Instant::now() + TIME_LIMIT;
    if let Some(index) = super::storage::load(root) {
        prefetch(root, &index, totals, &[], deadline);
    }
}

/// Queue reads in the kernel only. A foreground request cannot spend the
/// maintenance time budget, wait for a worker or depend on hint success.
pub(super) fn hint_chat_proofs(
    root: &Path,
    prefix: Option<&Run>,
    records: &[Proof],
    operations: &[Proof],
) {
    let mut hints = Hints {
        deadline: Instant::now() + CHAT_HINT_TIME,
        remaining: FILTER_BUDGET,
        request: |file: &File, offset, len| fadvise(file, offset, Some(len), Advice::WillNeed),
    };
    hints.chat_filters(
        root,
        prefix,
        records.iter().map(|proof| &proof.filter),
        operations.iter().map(|proof| &proof.filter),
    );
}

pub(super) fn prefetch(
    root: &Path,
    index: &Index,
    totals: &BTreeMap<String, UsageTotals>,
    partitions: &[crate::review_projection::ReviewPartition],
    pass_deadline: Instant,
) {
    let mut hints = Hints {
        deadline: pass_deadline.min(Instant::now() + TIME_LIMIT),
        remaining: HINT_BUDGET,
        request: |file: &File, offset, len| fadvise(file, offset, Some(len), Advice::WillNeed),
    };
    // Both the record and operation filters receive scattered probes. Let
    // the kernel skip cached pages and reduce read-ahead under pressure.
    let filters = index
        .proof
        .iter()
        .flat_map(|proof| &proof.parts)
        .chain(&index.operation_proofs)
        .map(|proof| {
            let run = &proof.filter;
            (run, 0..run.data_bytes())
        });
    hints.advise(root, filters, FILTER_BUDGET);

    // Keep the newest canonical operation partitions ahead of the first
    // timeline read. They are intentionally outside the clustered index while
    // late observations can still replace them. The caller has already
    // validated this descriptor. Bound the allowance and deduplicate index
    // files reused by unchanged partitions so this remains a small hint pass.
    let suffix_files = partitions
        .iter()
        .rev()
        .take(MAX_SUFFIX_PARTITIONS)
        .flat_map(|partition| {
            [
                partition.file.as_str(),
                partition.operation_index_file.as_str(),
            ]
        });
    hints.suffix(root, suffix_files, SUFFIX_BUDGET);

    // Keep the shared metadata ahead of any chat-specific payloads.
    let directories = index.blocks.values().map(|run| {
        let end = run.data_bytes();
        (run, end - blocks::directory_tail(end)..end)
    });
    hints.advise(root, directories, DIRECTORY_BUDGET);
    // A verified reduction substitutes for many individual chat blocks.
    // The global hint budget still includes every payload and marker byte.
    let mut prefixes = index
        .chat_prefixes
        .values()
        .map(|entry| &entry.run)
        .collect::<Vec<_>>();
    prefixes.sort_unstable_by_key(|run| Reverse(run.data_bytes()));
    hints.advise(
        root,
        prefixes.into_iter().map(|run| (run, 0..run.data_bytes())),
        HINT_BUDGET,
    );
    hints.chats(root, index, totals, DIRECTORY_READ_BUDGET);
}

struct Hints<F> {
    deadline: Instant,
    remaining: u64,
    request: F,
}

impl<F: FnMut(&File, u64, NonZeroU64) -> rustix::io::Result<()>> Hints<F> {
    fn available(&self) -> bool {
        self.remaining > 0 && Instant::now() < self.deadline && crate::read_cancel::check().is_ok()
    }

    fn chat_filters<'a>(
        &mut self,
        root: &Path,
        prefix: Option<&Run>,
        records: impl IntoIterator<Item = &'a Run>,
        operations: impl Iterator<Item = &'a Run>,
    ) {
        // A single foreground deadline and byte budget cover all three
        // families. The record probe starts its own reads immediately next.
        let operations = operations
            .take(MAX_CHAT_OPERATION_FILES)
            .map(|run| (run, 0..run.data_bytes()));
        self.advise(root, operations, CHAT_OPERATION_BUDGET);
        if let Some(run) = prefix {
            self.advise(
                root,
                std::iter::once((run, 0..run.data_bytes())),
                super::prefix::MAX_BYTES,
            );
        }
        let records = records.into_iter().map(|run| (run, 0..run.data_bytes()));
        self.advise(root, records, self.remaining);
    }

    fn issue(&mut self, file: &File, range: Range<u64>) -> u64 {
        let before = self.remaining;
        let mut offset = range.start;
        while offset < range.end && self.available() {
            // A zero length means the rest of the file to posix_fadvise.
            // Charge attempted bytes even if a filesystem declines the hint.
            let Some(len) =
                NonZeroU64::new(self.remaining.min(CHUNK_BYTES).min(range.end - offset))
            else {
                break;
            };
            self.remaining -= len.get();
            if (self.request)(file, offset, len).is_err() {
                break;
            }
            offset += len.get();
        }
        before - self.remaining
    }

    fn advise<'a>(
        &mut self,
        root: &Path,
        ranges: impl Iterator<Item = (&'a Run, Range<u64>)>,
        mut budget: u64,
    ) {
        for (run, range) in ranges.take(MAX_FILES_PER_KIND) {
            if budget == 0 || !self.available() {
                return;
            }
            // A concurrent sweep can win between files. Pin and recheck both
            // stamps for this one run only, exactly as the foreground reader does.
            let Some(pin) = run.pin(root) else { continue };
            self.issue(&pin, 0..MARKER_BYTES);
            if !self.available() {
                return;
            }
            let Ok(file) = File::open(root.join("segments").join(&run.file)) else {
                continue;
            };
            let end = range.end.min(range.start.saturating_add(budget));
            budget -= self.issue(&file, range.start..end);
        }
    }

    fn suffix<'a>(&mut self, root: &Path, files: impl Iterator<Item = &'a str>, mut budget: u64) {
        let mut seen = HashSet::new();
        for file in files {
            if budget == 0 || !self.available() {
                return;
            }
            if !seen.insert(file) {
                continue;
            }
            let Ok(path) = crate::review_storage::segment_path(root, file) else {
                continue;
            };
            let Ok(path_before) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if !path_before.is_file() {
                continue;
            }
            let Ok(input) = File::open(&path) else {
                continue;
            };
            let Ok(before) = input.metadata() else {
                continue;
            };
            if !same_file(&path_before, &before) {
                continue;
            }
            let bytes = before.len();
            if bytes == 0 {
                continue;
            }
            let end = bytes.min(budget);
            // Canonical files are immutable. Keep the validated handle through
            // the hint without holding a store-wide reader lock.
            let hinted = self.issue(&input, 0..end);
            budget -= hinted;
        }
    }

    fn chats(
        &mut self,
        root: &Path,
        index: &Index,
        totals: &BTreeMap<String, UsageTotals>,
        mut read_budget: u64,
    ) {
        if index.blocks.is_empty() || !self.available() {
            return;
        }
        let mut largest = BinaryHeap::with_capacity(MAX_CHATS + 1);
        for (thread, total) in totals {
            if !self.available() {
                return;
            }
            if total.records > 0 {
                largest.push(Reverse((total.records, thread)));
                if largest.len() > MAX_CHATS {
                    largest.pop();
                }
            }
        }
        let mut chats = Vec::new();
        for Reverse((_, thread)) in largest.into_sorted_vec() {
            let key = blocks::thread_key(thread);
            if !chats.iter().any(|(seen, _)| *seen == key) {
                chats.push((key, Vec::new()));
            }
        }
        if chats.is_empty() {
            return;
        }

        // Read each directory once. Bound both the reads and the number of
        // addresses saved, then spend the remaining hints largest chat first.
        let mut ranges: Vec<(usize, Range<u64>)> = Vec::new();
        'runs: for run in index.blocks.values().take(MAX_FILES_PER_KIND) {
            if read_budget < blocks::TRAILER || !self.available() {
                break;
            }
            let Some(_pin) = run.pin(root) else { continue };
            let Ok(mut file) = File::open(root.join("segments").join(&run.file)) else {
                continue;
            };
            let Ok(directory) =
                blocks::read_directory(&mut file, run.data_bytes(), blocks::TRAILER, |bytes| {
                    if !self.available() || bytes > read_budget {
                        return Err(invalid("review directory prefetch budget exhausted"));
                    }
                    read_budget -= bytes;
                    Ok(())
                })
            else {
                continue;
            };
            ranges.clear();
            for (rank, (key, _)) in chats.iter().enumerate() {
                let found = directory.visit(key, |range, _| {
                    if !self.available() {
                        return Err(invalid("review block prefetch stopped"));
                    }
                    if let Some((previous, last)) = ranges.last_mut()
                        && *previous == rank
                        && last.end == range.start
                    {
                        last.end = range.end;
                    } else {
                        ranges.push((rank, range));
                    }
                    Ok(())
                });
                if found.is_err() {
                    continue 'runs;
                }
            }
            // Commit addresses only after validating all matches in this run.
            for (rank, range) in ranges.drain(..) {
                chats[rank].1.push((run, range));
            }
        }
        for (_, ranges) in chats {
            // The original pin is gone. Revalidate before issuing any hint.
            self.advise(root, ranges.into_iter(), self.remaining);
        }
    }
}

#[cfg(test)]
#[path = "review_accelerator_warm_tests.rs"]
mod tests;
