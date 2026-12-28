//! Share the same bounded range readers across every proof in a batch.
//! Only the caller applies candidate IDs, and only a complete probe may
//! exclude anything from the normal lookup.
use std::collections::HashMap;
use std::collections::VecDeque;
use std::fs::File;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::Path;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;

use super::Ids;
use super::KEY_BYTES;
use super::PAGE_BYTES;
use super::Page;
use super::Proof;
use crate::read_cancel::check;
use crate::review_accelerator::blocks::read_ordered;
use crate::review_state::invalid;

// Each read covers at most 2 MiB, bridging gaps of at most 256 KiB.
const MAX_READ_PAGES: usize = 64;
const MAX_GAP_PAGES: usize = 8;
// Charge a full page even for a short final page. Retain at most 128 MiB
// per process, with no files, pins or query-specific answers in the cache.
const MAX_CACHED_PAGES: usize = (128 << 20) / PAGE_BYTES;

static CACHE: LazyLock<Mutex<VerifiedPages>> = LazyLock::new(Mutex::default);

#[derive(Default)]
struct VerifiedPages {
    pages: HashMap<String, Arc<[u8]>>,
    order: VecDeque<String>,
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    hinted: bool,
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    tree_hinted: bool,
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    prefixes: VecDeque<String>,
}

impl VerifiedPages {
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    fn claim_hints(&mut self) -> bool {
        if self.hinted || !self.pages.is_empty() {
            return false;
        }
        self.hinted = true;
        true
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    fn claim_prefix(&mut self, file: &str) -> bool {
        if self.prefixes.iter().any(|name| name == file) {
            return false;
        }
        if self.prefixes.len() == super::super::prefix::MAX_CHATS {
            self.prefixes.pop_front();
        }
        self.prefixes.push_back(file.to_owned());
        true
    }

    fn insert(&mut self, checksum: &str, bytes: &[u8]) {
        if self.pages.contains_key(checksum) {
            return;
        }
        if self.pages.len() == MAX_CACHED_PAGES
            && let Some(old) = self.order.pop_front()
        {
            self.pages.remove(&old);
        }
        self.order.push_back(checksum.to_owned());
        self.pages.insert(checksum.to_owned(), Arc::from(bytes));
    }
}

#[derive(Clone, Copy)]
struct Columns<'a> {
    group: usize,
    file: &'a str,
    bytes: u64,
    low: &'a [Page],
    high: Option<(&'a Path, &'a [Page])>,
}

struct Range<'a> {
    columns: Columns<'a>,
    start: usize,
    end: usize,
    pages: Vec<(usize, &'a [u64])>,
}

impl Range<'_> {
    fn page<'a>(&self, bytes: &'a [u8], index: usize) -> &'a [u8] {
        let offset = index * PAGE_BYTES - self.start;
        &bytes[offset..bytes.len().min(offset + PAGE_BYTES)]
    }
}

struct Plan<'a> {
    cache: &'a Mutex<VerifiedPages>,
    ranges: Vec<Range<'a>>,
}

// Each candidate can require one page plus at most one coalesced gap
// to its predecessor. Let sparse probes fetch only their actual ranges.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
fn may_span_filter(pages: usize, candidates: u64) -> bool {
    let gaps = candidates
        .saturating_sub(1)
        .saturating_mul(MAX_GAP_PAGES as u64);
    pages != 0 && candidates.saturating_add(gaps) >= pages as u64
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
impl super::super::Index {
    /// Start cold reads during routing-page verification. This index has
    /// passed its own checksum, but is not yet a source of report facts.
    pub(in crate::review_accelerator) fn during_projection<T>(
        &self,
        reader: &crate::UsageReader,
        range: crate::TimeRange,
        filter: &crate::UsageFilter,
        read: impl FnOnce() -> crate::Result<T>,
    ) -> crate::Result<T> {
        use super::super::warm;
        check()?;
        let Some(scope) = crate::report_query::ChatScope::select(reader, filter) else {
            return read();
        };
        let manifest = &reader.manifest;
        if manifest.retired_review_contributions != 0
            || !manifest.correction_files.is_empty()
            || !reader.corrections.is_empty()
            || self.operations.len() > crate::review_storage::MAX_PARQUET_FILES
            || manifest
                .thread_totals
                .get(scope.thread)
                .is_none_or(|row| row.records < 200_000)
        {
            return read();
        }
        let full = !self.contributions.is_empty()
            && self
                .contributions
                .iter()
                .all(|run| range.start_ms() <= run.first && run.last < range.end_ms());
        let saved = full
            .then(|| {
                self.chat_prefixes
                    .get(&super::super::prefix::key(scope.thread))
            })
            .flatten();
        // Avoid faulting in whole filters speculatively when the prefix
        // may already cover them. The real probe checks each group itself.
        let checked = saved.is_some_and(|entry| {
            entry
                .alias_checks
                .as_ref()
                .is_some_and(|checks| !checks.is_empty())
        });
        let saved = saved.map(|entry| &entry.run);
        let (cold, prefix, members) = {
            let Ok(mut cache) = CACHE.try_lock() else {
                return read();
            };
            let cold = full && cache.claim_hints();
            let prefix = saved.filter(|run| cache.claim_prefix(&run.file));
            let members = filter
                .thread_ids
                .as_ref()
                .filter(|ids| ids.len() > 1 && !std::mem::replace(&mut cache.tree_hinted, true));
            (cold, prefix, members)
        };
        if !cold && prefix.is_none() && members.is_none() {
            return read();
        }
        let records = self.proof.as_ref().filter(|proof| {
            if !cold || manifest.retired_observations == 0 {
                return false;
            }
            // Only the unclustered append and accepted journal reach the
            // foreground proof. This estimate never proves any ID absent.
            let unclustered = self
                .contributions
                .iter()
                .fold(manifest.snapshot_totals.records, |left, run| {
                    left.saturating_sub(run.rows)
                });
            let candidates = unclustered.saturating_add(reader.records.len() as u64);
            manifest.raw_admission_cutoff_at_ms.is_some_and(|cutoff| {
                range.start_ms() < cutoff
                    && proof.covers(cutoff)
                    && may_span_filter(
                        proof
                            .parts
                            .iter()
                            .map(|part| part.pages.len() / Ids::Record.columns())
                            .sum(),
                        candidates,
                    )
            })
        });
        let request = warm::Foreground {
            root: &reader.root,
            index: self,
            range,
            thread: scope.thread,
            members,
            saved,
            prefix,
            records: records.map_or(&[][..], |proof| &proof.parts),
            operations: if cold && !checked {
                &self.operation_proofs
            } else {
                &[]
            },
        };
        request.during(read)
    }
}

impl Proof {
    pub(in crate::review_accelerator) fn probe<'a>(
        root: &'a Path,
        ids: Ids,
        proofs: impl IntoIterator<Item = &'a Proof>,
        hashes: &[u64],
        mut candidate: impl FnMut(u64) -> Option<()>,
    ) -> Option<()> {
        Self::probe_groups(root, ids, proofs, hashes, |_, hash| candidate(hash))
    }

    /// Preserve the source of each possible match through both the page
    /// cache and the ordered range queue. Only a complete probe can prune.
    pub(in crate::review_accelerator) fn probe_groups<'a>(
        root: &'a Path,
        ids: Ids,
        proofs: impl IntoIterator<Item = &'a Proof>,
        hashes: &[u64],
        mut candidate: impl FnMut(usize, u64) -> Option<()>,
    ) -> Option<()> {
        let mut plan = Plan {
            cache: &CACHE,
            ranges: Vec::new(),
        };
        for (group, proof) in proofs.into_iter().enumerate() {
            if !proof.valid(ids) {
                return None;
            }
            let (low, high) = proof.pages.split_at(proof.pages.len() / ids.columns());
            // A record proof's parts are disjoint full-hash ranges. The
            // final page bounds the upper end, even on a short last file.
            let start = hashes.partition_point(|hash| *hash < proof.first_hash);
            plan.add(
                Columns {
                    group,
                    file: &proof.filter.file,
                    bytes: ids.column_bytes(&proof.filter),
                    low,
                    high: (ids == Ids::Record).then_some((root, high)),
                },
                &hashes[start..],
                || proof.filter.pin(root).map(drop),
                &mut candidate,
            )?;
        }
        plan.run(
            |file, offset, bytes| {
                let mut input = File::open(root.join("segments").join(file))?;
                input.seek(SeekFrom::Start(offset))?;
                input.read_exact(bytes)
            },
            candidate,
        )
    }
}

impl<'a> Plan<'a> {
    fn add(
        &mut self,
        columns: Columns<'a>,
        mut pending: &'a [u64],
        mut confirm: impl FnMut() -> Option<()>,
        mut candidate: impl FnMut(usize, u64) -> Option<()>,
    ) -> Option<()> {
        let mut confirmed = false;
        let size = usize::try_from(columns.bytes).ok()?;
        while let Some(&next) = pending.first() {
            check().ok()?;
            let index = columns.low.partition_point(|page| page.last < next);
            let Some(page) = columns.low.get(index) else {
                // All remaining hashes exceed the maximum indexed hash.
                break;
            };
            let count = pending.partition_point(|hash| *hash <= page.last);
            let (wanted, rest) = pending.split_at(count);
            pending = rest;
            let start = index.checked_mul(PAGE_BYTES)?;
            let length = size.checked_sub(start)?.min(PAGE_BYTES);
            let cached = self.cache.try_lock().ok().and_then(|cache| {
                cache
                    .pages
                    .get(&page.checksum)
                    .filter(|bytes| bytes.len() == length)
                    .cloned()
            });
            if let Some(bytes) = cached {
                // The caller holds its original pin. Recheck both file
                // stamps once per proof before relying on any cached bytes.
                if !confirmed {
                    confirm()?;
                    confirmed = true;
                }
                columns.visit(index, &bytes, wanted, &mut candidate)?;
                continue;
            }
            let end = start + length;
            if let Some(range) = self.ranges.last_mut()
                && range.columns.group == columns.group
                && range.columns.file == columns.file
                && start >= range.end
                && start - range.end <= MAX_GAP_PAGES * PAGE_BYTES
                && end - range.start <= MAX_READ_PAGES * PAGE_BYTES
            {
                range.pages.push((index, wanted));
                range.end = end;
            } else {
                self.ranges.push(Range {
                    columns,
                    start,
                    end,
                    pages: vec![(index, wanted)],
                });
            }
        }
        Some(())
    }

    fn run(
        self,
        read: impl Fn(&str, u64, &mut [u8]) -> std::io::Result<()> + Sync,
        mut candidate: impl FnMut(usize, u64) -> Option<()>,
    ) -> Option<()> {
        if self.ranges.is_empty() {
            return check().ok();
        }
        // A single queue avoids nesting a pool per file. Each reader holds
        // at most one queued range and one being filled.
        let ranges = self.ranges.iter().collect::<Vec<_>>();
        read_ordered(
            &ranges,
            |&range, emit| {
                let size = range.end - range.start;
                let mut bytes = Vec::new();
                bytes
                    .try_reserve_exact(size)
                    .map_err(|_| invalid("review proof read exceeds memory budget"))?;
                bytes.resize(size, /*value*/ 0);
                read(range.columns.file, range.start as u64, &mut bytes)?;
                // Verify cold pages on the same bounded readers while the
                // caller searches earlier ranges and fills the shared cache.
                for &(index, _) in &range.pages {
                    let page = &range.columns.low[index];
                    let data = range.page(&bytes, index);
                    if data.is_empty() || blake3::hash(data).to_hex().as_str() != page.checksum {
                        return Err(invalid("invalid review proof page"));
                    }
                }
                emit((range, bytes))
            },
            |(range, bytes)| {
                for &(index, wanted) in &range.pages {
                    check()?;
                    let data = range.page(&bytes, index);
                    if let Ok(mut cache) = self.cache.try_lock() {
                        cache.insert(&range.columns.low[index].checksum, data);
                    }
                    range
                        .columns
                        .visit(index, data, wanted, &mut candidate)
                        .ok_or_else(|| invalid("inconclusive review proof"))?;
                }
                Ok(())
            },
        )
        .ok()
    }
}

impl Columns<'_> {
    fn visit(
        &self,
        index: usize,
        bytes: &[u8],
        wanted: &[u64],
        candidate: &mut impl FnMut(usize, u64) -> Option<()>,
    ) -> Option<()> {
        let (keys, extra) = bytes.as_chunks::<KEY_BYTES>();
        if !extra.is_empty() {
            return None;
        }
        let mut upper = Vec::new();
        for &hash in wanted {
            let low = hash as u32;
            if keys
                .binary_search_by_key(&low, |key| u32::from_be_bytes(*key))
                .is_err()
            {
                continue;
            }
            if let Some((root, high)) = self.high {
                // Load the matching high page at most once, even for many
                // collisions. A short last page starts at the same relative
                // offset in both columns. Never infer absence on an I/O error.
                if upper.is_empty() {
                    check().ok()?;
                    let mut file = File::open(root.join("segments").join(self.file)).ok()?;
                    let offset = self.bytes.checked_add((index * PAGE_BYTES) as u64)?;
                    file.seek(SeekFrom::Start(offset)).ok()?;
                    upper.try_reserve_exact(bytes.len()).ok()?;
                    upper.resize(bytes.len(), /*value*/ 0);
                    file.read_exact(&mut upper).ok()?;
                    if blake3::hash(&upper).to_hex().as_str() != high.get(index)?.checksum {
                        return None;
                    }
                    check().ok()?;
                }
                // Equal low words are adjacent and ordered by high word.
                let first = keys.partition_point(|key| u32::from_be_bytes(*key) < low);
                let end = keys.partition_point(|key| u32::from_be_bytes(*key) <= low);
                let high = (hash >> 32) as u32;
                if upper.as_chunks::<KEY_BYTES>().0[first..end]
                    .binary_search_by_key(&high, |key| u32::from_be_bytes(*key))
                    .is_err()
                {
                    continue;
                }
            }
            candidate(self.group, hash)?;
        }
        Some(())
    }
}

#[cfg(test)]
#[path = "review_accelerator_proof_tests.rs"]
mod tests;
