//! Best-effort page-cache hints for the immutable files shared by many
//! historical reads. Never scan chat payloads or depend on cache residency.
use std::fs::File;
use std::num::NonZeroU64;
use std::ops::Range;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use rustix::fs::Advice;
use rustix::fs::fadvise;

use super::Index;
use super::Run;

const TIME_LIMIT: Duration = Duration::from_millis(/*millis*/ 500);
const MAX_FILES_PER_KIND: usize = 256;
const FILTER_BUDGET: u64 = 128 << 20;
const DIRECTORY_BUDGET: u64 = 8 << 20;
const MARKER_BYTES: NonZeroU64 = NonZeroU64::new(4 << 10).unwrap();
const CHUNK_BYTES: u64 = 128 << 10;

pub(super) fn prefetch(root: &Path, index: &Index, pass_deadline: Instant) {
    let deadline = pass_deadline.min(Instant::now() + TIME_LIMIT);
    let will_need = |file: &File, offset, len| fadvise(file, offset, Some(len), Advice::WillNeed);
    // Both the record and operation filters receive scattered probes. Let
    // the kernel skip cached pages and reduce read-ahead under pressure.
    let filters = index
        .proof
        .iter()
        .chain(&index.operation_proofs)
        .map(|proof| {
            let run = &proof.filter;
            (run, 0..run.data_bytes())
        });
    advise(root, filters, FILTER_BUDGET, deadline, will_need);

    // Match the small and large tail reads in blocks::read_blocks. The
    // marker for each typed supplement was already read during refresh.
    let directories = index.blocks.values().map(|run| {
        let end = run.data_bytes();
        let tail = if end <= 8 << 20 { 16 << 10 } else { 128 << 10 };
        (run, end.saturating_sub(tail)..end)
    });
    advise(root, directories, DIRECTORY_BUDGET, deadline, will_need);
}

fn advise<'a>(
    root: &Path,
    ranges: impl Iterator<Item = (&'a Run, Range<u64>)>,
    mut remaining: u64,
    deadline: Instant,
    mut request: impl FnMut(&File, u64, NonZeroU64) -> rustix::io::Result<()>,
) {
    for (run, range) in ranges.take(MAX_FILES_PER_KIND) {
        if remaining == 0 || Instant::now() >= deadline || crate::read_cancel::check().is_err() {
            return;
        }
        // A concurrent sweep can win between files. Pin and recheck both
        // stamps for this one run only, exactly as the foreground reader does.
        let Some(pin) = run.pin(root) else { continue };
        let _ = request(&pin, /*offset*/ 0, MARKER_BYTES);
        let Ok(file) = File::open(root.join("segments").join(&run.file)) else {
            continue;
        };
        let mut offset = range.start;
        while offset < range.end {
            if Instant::now() >= deadline || crate::read_cancel::check().is_err() {
                return;
            }
            // A zero length means the rest of the file to posix_fadvise.
            // Charge attempted bytes even if a filesystem declines the hint.
            let Some(len) = NonZeroU64::new(remaining.min(CHUNK_BYTES).min(range.end - offset))
            else {
                return;
            };
            remaining -= len.get();
            if request(&file, offset, len).is_err() {
                break;
            }
            offset += len.get();
        }
    }
}

#[cfg(test)]
#[path = "review_accelerator_warm_tests.rs"]
mod tests;
