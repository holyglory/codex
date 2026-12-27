//! A tree can touch hundreds of tiny, neighboring blocks in one run.
//! Seek in physical order and verify each selected block independently.
use std::collections::BTreeSet;
use std::fs::File;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::ops::ControlFlow;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use super::Blocks;
use super::KEY_BYTES;
use super::MAX_BLOCK_BYTES;
use super::MAX_DIRECTORY;
use super::READERS;
use super::RECORD;
use super::Run;
use super::codec;
use super::directory_tail;
use super::read_directory;
use super::read_ordered;
use super::scope_keys;
use crate::Result;
use crate::review_state::invalid;

struct Address<'a> {
    thread: &'a str,
    range: Range<u64>,
    checksum: [u8; 32],
}

type Batch<'a> = Vec<(&'a str, bytes::Bytes)>;

#[derive(Default)]
pub(super) struct ReadStats {
    blocks: AtomicUsize,
    selected_bytes: AtomicUsize,
    seeks: AtomicUsize,
    read_bytes: AtomicUsize,
    max_seeks: AtomicUsize,
}

impl<'a> Blocks<'a> {
    /// Fetch independently addressed blocks in parallel, retaining only
    /// complete, in-order files. On overflow discard the attempt and let
    /// the caller stream the same pinned runs.
    pub(crate) fn read_ahead(
        &self,
        members: Option<&'a BTreeSet<String>>,
        covered: usize,
        budget: usize,
        check: impl Fn() -> Result<()> + Sync,
    ) -> Result<Option<Vec<Batch<'a>>>> {
        let keys = scope_keys(self.thread, members);
        let remaining = AtomicUsize::new(budget);
        let next = AtomicUsize::new(0);
        let mut ordered = vec![Vec::new(); self.files.len()];
        let readers = self.files.len().min(READERS);
        let stats = std::env::var_os("CODEX_USAGE_PROFILE_REPORT")
            .is_some_and(|v| v == "1")
            .then(ReadStats::default);
        let result = read_ordered(
            &[(); READERS][..readers],
            |_, emit| {
                let mut output = Vec::new();
                while remaining.load(Ordering::Relaxed) != 0 {
                    check()?;
                    let index = next.fetch_add(1, Ordering::Relaxed);
                    let Some((run, _pin)) = self.files.get(index) else {
                        break;
                    };
                    let skip = usize::from(index < covered);
                    let mut rows = Vec::new();
                    read_blocks(
                        self.root,
                        run,
                        &keys[skip..],
                        &check,
                        stats.as_ref(),
                        &mut |batch| {
                            // A raw Bytes slice also retains its header and thread.
                            // Allow for vector growth as well as decoded payloads.
                            let charge = batch
                                .iter()
                                .map(|row| {
                                    2 * std::mem::size_of_val(row) + 4 + row.0.len() + row.1.len()
                                })
                                .sum::<usize>();
                            if remaining
                                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                                    n.checked_sub(charge)
                                })
                                .is_err()
                            {
                                remaining.store(0, Ordering::Relaxed);
                                return Ok(ControlFlow::Break(()));
                            }
                            rows.extend(batch);
                            Ok(ControlFlow::Continue(()))
                        },
                    )?;
                    output.push((index, rows));
                }
                emit(output)
            },
            |output| {
                for (index, rows) in output {
                    ordered[index] = rows;
                }
                Ok(())
            },
        );
        check()?;
        // A capacity miss must never hide a concurrent failed read.
        result?;
        if let Some(stats) = stats {
            eprintln!(
                "usage-report-blocks {}",
                serde_json::json!({
                    "files": self.files.len(), "blocks": stats.blocks.into_inner(),
                    "selectedBytes": stats.selected_bytes.into_inner(), "readBytes": stats.read_bytes.into_inner(),
                    "seeks": stats.seeks.into_inner(), "maxSeeksPerFile": stats.max_seeks.into_inner(),
                    "bufferedBytes": budget - remaining.load(Ordering::Relaxed)
                })
            );
        }
        if remaining.into_inner() == 0 {
            return Ok(None);
        }
        Ok(Some(ordered))
    }

    pub(crate) fn visit_prepared(
        &self,
        members: Option<&BTreeSet<String>>,
        covered: usize,
        buffered: Option<Vec<Batch<'_>>>,
        mut visit: impl FnMut(&str, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let Some(files) = buffered else {
            return self.visit_scope(members, covered, visit);
        };
        for (thread, block) in files.into_iter().flatten() {
            crate::read_cancel::check()?;
            visit(thread, &block)?;
        }
        Ok(())
    }
}

fn selected_addresses<'a>(
    directory: &super::Directory,
    keys: &[(&'a str, [u8; KEY_BYTES])],
) -> Result<Vec<Address<'a>>> {
    let mut addresses = Vec::new();
    for &(thread, key) in keys {
        directory.visit(&key, |range, checksum| {
            if addresses.len() >= MAX_DIRECTORY / RECORD {
                return Err(invalid("too many review thread addresses"));
            }
            addresses.push(Address {
                thread,
                range,
                checksum: checksum
                    .try_into()
                    .map_err(|_| invalid("invalid block digest"))?,
            });
            Ok(())
        })?;
    }
    if keys.len() > 1 {
        addresses.sort_unstable_by_key(|row| row.range.start);
    }
    Ok(addresses)
}

fn spans<'a, 'b>(
    bytes: u64,
    keys: usize,
    addresses: &'a [Address<'b>],
) -> impl Iterator<Item = (&'a [Address<'b>], Range<u64>)> {
    // Bound both the largest span and the total extra input per file.
    // Never parse or return the contents of a gap between selected ranges.
    let (mut gaps, max_gap) = if bytes > 8 << 20 {
        (1 << 20, 128 << 10)
    } else {
        (256 << 10, 64 << 10)
    };
    let mut pending = addresses;
    std::iter::from_fn(move || {
        let first = pending.first()?;
        let start = first.range.start;
        let mut end = first.range.end;
        let mut count = 1;
        for next in &pending[1..] {
            let gap = next.range.start.saturating_sub(end);
            if keys == 1 || gap > gaps || gap > max_gap || next.range.end > start + (2 << 20) {
                break;
            }
            end = end.max(next.range.end);
            gaps -= gap;
            count += 1;
        }
        let (group, rest) = pending.split_at(count);
        pending = rest;
        Some((group, start..end))
    })
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
impl super::Directory {
    /// Match the exact foreground reads, including the small intervals
    /// between neighbors. Advising only the payloads would miss those pages.
    pub(in crate::review_accelerator) fn hint_ranges(
        &self,
        bytes: u64,
        keys: &[(&str, [u8; KEY_BYTES])],
        mut advise: impl FnMut(Range<u64>) -> bool,
    ) -> Result<()> {
        let addresses = selected_addresses(self, keys)?;
        let buffered = self.start - self.skip as u64;
        for (_, range) in spans(bytes, keys.len(), &addresses) {
            if range.start < buffered && !advise(range) {
                break;
            }
        }
        Ok(())
    }
}

pub(super) fn read_blocks<'a>(
    root: &Path,
    run: &Run,
    keys: &[(&'a str, [u8; KEY_BYTES])],
    check: &impl Fn() -> Result<()>,
    stats: Option<&ReadStats>,
    emit: &mut dyn FnMut(Batch<'a>) -> Result<ControlFlow<()>>,
) -> Result<()> {
    check()?;
    let mut file = File::open(root.join("segments").join(&run.file))?;
    let bytes = run.data_bytes();
    let directory = read_directory(&mut file, bytes, directory_tail(bytes), |_| Ok(()))?;
    let addresses = selected_addresses(&directory, keys)?;
    if let Some(stats) = stats {
        stats.blocks.fetch_add(addresses.len(), Ordering::Relaxed);
        let size = addresses
            .iter()
            .map(|row| (row.range.end - row.range.start) as usize)
            .sum();
        stats.selected_bytes.fetch_add(size, Ordering::Relaxed);
    }

    let mut seeks = 0;
    let mut batch = Vec::new();
    let mut queued = 0;
    for (group, Range { start, end }) in spans(bytes, keys.len(), &addresses) {
        check()?;
        let count = group.len();
        // The trailer read often already includes the last few payloads.
        let buffered = directory.start - directory.skip as u64;
        let mut span = if start >= buffered {
            directory.buffer[(start - buffered) as usize..(end - buffered) as usize].to_vec()
        } else {
            file.seek(SeekFrom::Start(start))?;
            let mut span = vec![0; (end - start) as usize];
            file.read_exact(&mut span)?;
            seeks += 1;
            if let Some(stats) = stats {
                stats.read_bytes.fetch_add(span.len(), Ordering::Relaxed);
            }
            span
        };
        for address in group {
            check()?;
            let range = &address.range;
            let block = if count == 1 {
                std::mem::take(&mut span)
            } else {
                span[(range.start - start) as usize..(range.end - start) as usize].to_vec()
            };
            if blake3::hash(&block).as_bytes() != &address.checksum {
                return Err(invalid("damaged review thread block"));
            }
            let Some(payload) = codec::decode(block, address.thread)? else {
                continue;
            };
            if keys.len() == 1 {
                if emit(vec![(address.thread, payload)])?.is_break() {
                    return Ok(());
                }
                continue;
            }
            // A reader must be able to fetch the rest of a sparse run while
            // the caller drains an earlier file. Charge decompressed bytes.
            if !batch.is_empty() && (queued + payload.len() > MAX_BLOCK_BYTES || batch.len() >= 128)
            {
                if emit(std::mem::take(&mut batch))?.is_break() {
                    return Ok(());
                }
                queued = 0;
            }
            queued += payload.len();
            batch.push((address.thread, payload));
        }
    }
    if let Some(stats) = stats {
        stats.seeks.fetch_add(seeks, Ordering::Relaxed);
        stats.max_seeks.fetch_max(seeks, Ordering::Relaxed);
    }
    if !batch.is_empty() {
        return emit(batch).map(|_| ());
    }
    Ok(())
}
