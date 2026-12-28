//! Best-effort page-cache hints for the immutable files shared by many
//! historical reads. Never scan chat payloads or depend on cache residency.
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::BinaryHeap;
use std::collections::HashSet;
use std::fs::File;
use std::fs::Metadata;
use std::num::NonZeroU64;
use std::ops::Range;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use rustix::fs::Advice;
use rustix::fs::fadvise;

use super::Index;
use super::Run;
use super::blocks;
use super::proof::Ids;
use super::proof::Proof;
use crate::UsageTotals;
use crate::review_state::invalid;

const TIME_LIMIT: Duration = Duration::from_millis(/*millis*/ 2500);
const MAX_FILES_PER_KIND: usize = 256;
const MAX_CHATS: usize = 16;
const HINT_BUDGET: u64 = 256 << 20;
const FILTER_BUDGET: u64 = 128 << 20;
const CHAT_HINT_TIME: Duration = Duration::from_millis(/*millis*/ 128);
const CHAT_RECORD_BUDGET: u64 = 96 << 20;
const CHAT_BLOCK_BUDGET: u64 = 16 << 20;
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

/// References only the already loaded candidate. Hints authorize neither a
/// file selection nor an ID lookup, including on an index replacement.
pub(super) struct Foreground<'a> {
    pub(super) root: &'a Path,
    pub(super) index: &'a Index,
    pub(super) range: crate::TimeRange,
    pub(super) thread: &'a str,
    pub(super) members: Option<&'a BTreeSet<String>>,
    pub(super) saved: Option<&'a Run>,
    pub(super) prefix: Option<&'a Run>,
    pub(super) records: &'a [Proof],
    pub(super) operations: &'a [Proof],
}

impl Foreground<'_> {
    pub(super) fn during<T>(self, read: impl FnOnce() -> crate::Result<T>) -> crate::Result<T> {
        static ACTIVE: Mutex<()> = Mutex::new(());
        let Ok(_permit) = ACTIVE.try_lock() else {
            return read();
        };
        let done = AtomicBool::new(false);
        let check = crate::read_cancel::scoped_check();
        let deadline = Instant::now() + CHAT_HINT_TIME;
        std::thread::scope(|scope| {
            let helper = std::thread::Builder::new()
                .name("usage-review-hints".into())
                .spawn_scoped(scope, || {
                    let stopped = || done.load(Ordering::Acquire) || check().is_err();
                    let mut hints = Hints {
                        deadline,
                        remaining: FILTER_BUDGET,
                        stopped: &stopped,
                        request: |file: &File, offset, len| {
                            fadvise(file, offset, Some(len), Advice::WillNeed)
                        },
                    };
                    let _ = crate::report::ReportProfile::preparation().stage(
                        "chat_proof_hints",
                        || {
                            hints.chat_prefix_and_records(
                                self.root,
                                self.prefix,
                                self.records.iter().map(|proof| &proof.filter),
                            );
                            hints.selected_blocks(&self);
                            hints.filters(
                                self.root,
                                self.operations
                                    .iter()
                                    .take(MAX_CHAT_OPERATION_FILES)
                                    .map(|proof| &proof.filter),
                                CHAT_OPERATION_BUDGET,
                            );
                            Ok(())
                        },
                    );
                });
            let result = read();
            done.store(true, Ordering::Release);
            if let Ok(helper) = helper {
                let _ = helper.join();
            }
            crate::read_cancel::check()?;
            result
        })
    }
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
        stopped: &|| false,
        request: |file: &File, offset, len| fadvise(file, offset, Some(len), Advice::WillNeed),
    };
    // Both the record and operation filters receive scattered probes. Let
    // the kernel skip cached pages and reduce read-ahead under pressure.
    hints.shared_filters(
        root,
        index
            .proof
            .iter()
            .flat_map(|proof| &proof.parts)
            .map(|proof| &proof.filter),
        index.operation_proofs.iter().map(|proof| &proof.filter),
    );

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

struct Hints<'a, F> {
    deadline: Instant,
    remaining: u64,
    stopped: &'a dyn Fn() -> bool,
    request: F,
}

impl<F: FnMut(&File, u64, NonZeroU64) -> rustix::io::Result<()>> Hints<'_, F> {
    fn available(&self) -> bool {
        self.remaining > 0
            && Instant::now() < self.deadline
            && !(self.stopped)()
            && crate::read_cancel::check().is_ok()
    }

    /// Full chats need only their uncovered suffix. For a tree, exclude
    /// the saved thread alone in each covered file, just as in the read.
    fn selected_blocks(&mut self, request: &Foreground<'_>) {
        if !self.available() || (request.members.is_none() && request.saved.is_none()) {
            return;
        }
        let mut directories = DIRECTORY_READ_BUDGET;
        let mut payloads = CHAT_BLOCK_BUDGET;
        let covered = if let Some(saved) = request.saved {
            let size = saved.marker_bytes();
            if size > (64 << 10) || size > self.remaining || saved.source_count > super::MAX_PINS {
                return;
            }
            self.remaining -= size;
            let Some((_pin, files)) = saved.pin_sources(request.root) else {
                return;
            };
            files
        } else {
            Vec::new()
        };
        let keys = blocks::scope_keys(request.thread, request.members);
        for (source, run) in request.index.hint_runs(MAX_FILES_PER_KIND) {
            if directories < blocks::TRAILER || payloads == 0 || !self.available() {
                break;
            }
            let skip = usize::from(covered.binary_search(&source.file).is_ok());
            if keys.len() == skip || !run.overlaps(request.range) {
                continue;
            }
            let Some(_pin) = run.pin(request.root) else {
                continue;
            };
            let Ok(mut file) = File::open(request.root.join("segments").join(&run.file)) else {
                continue;
            };
            let bytes = run.data_bytes();
            let Ok(directory) =
                blocks::read_directory(&mut file, bytes, blocks::directory_tail(bytes), |n| {
                    if !self.available() || n > directories || n > self.remaining {
                        return Err(invalid("review directory prefetch budget exhausted"));
                    }
                    directories -= n;
                    self.remaining -= n;
                    Ok(())
                })
            else {
                continue;
            };
            let _ = directory.hint_ranges(bytes, &keys[skip..], |range| {
                let end = range.end.min(range.start + payloads);
                payloads -= self.issue(&file, range.start..end);
                payloads > 0 && self.available()
            });
        }
    }

    fn chat_prefix_and_records<'a>(
        &mut self,
        root: &Path,
        prefix: Option<&Run>,
        records: impl Iterator<Item = &'a Run>,
    ) {
        // A selected checkpoint gates both suffixes. Advise it before
        // scattered directory reads can exhaust the short routing window.
        // All requests still share the same foreground byte allowance.
        if let Some(run) = prefix {
            self.filters(root, [run], super::prefix::MAX_BYTES);
        }
        self.record_filters(root, records, CHAT_RECORD_BUDGET);
    }

    fn shared_filters<'a>(
        &mut self,
        root: &Path,
        records: impl IntoIterator<Item = &'a Run>,
        operations: impl IntoIterator<Item = &'a Run>,
    ) {
        // Record parts share one allowance. Keep operation proofs ahead
        // of individual chat payloads even when that allowance is spent.
        self.record_filters(root, records, FILTER_BUDGET);
        self.filters(root, operations, CHAT_OPERATION_BUDGET);
    }

    fn record_filters<'a>(
        &mut self,
        root: &Path,
        runs: impl IntoIterator<Item = &'a Run>,
        budget: u64,
    ) {
        // Only a low-word hit needs the corresponding high page.
        self.advise(
            root,
            runs.into_iter()
                .map(|run| (run, 0..Ids::Record.column_bytes(run))),
            budget,
        );
    }

    fn filters<'a>(&mut self, root: &Path, runs: impl IntoIterator<Item = &'a Run>, budget: u64) {
        self.advise(
            root,
            runs.into_iter().map(|run| (run, 0..run.data_bytes())),
            budget,
        );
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
