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

struct Range<'a> {
    file: &'a str,
    start: usize,
    end: usize,
    pages: Vec<(usize, &'a Page, &'a [u64])>,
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
impl super::Selection {
    /// Operation aliases are known only after the chat fold. Let their
    /// immutable filters start arriving while this worker checks record IDs.
    /// Advice is opportunistic and never contributes to a proof.
    pub(crate) fn hint_cold_chat_proofs(
        &self,
        reader: &crate::UsageReader,
        thread: &str,
        range: crate::TimeRange,
        profile: &crate::report::ReportProfile<'_>,
    ) -> crate::Result<()> {
        if self.bounded_contribution_tail().is_none()
            || reader
                .manifest
                .thread_totals
                .get(thread)
                .is_none_or(|row| row.records < 200_000)
            || check().is_err()
        {
            return Ok(());
        }
        // Filters are shared across chats, checkpoint payloads are not.
        // Start this chat's read-ahead during the record proof and SQL setup
        // even when an unrelated first request already warmed the filters.
        let prefix = self
            .chat_prefixes
            .get(&crate::review_accelerator::prefix::key(thread))
            .map(|entry| &entry.run);
        let cold = CACHE.try_lock().is_ok_and(|mut cache| cache.claim_hints());
        if !cold && prefix.is_none() {
            return Ok(());
        }
        let record = self.contribution_tail.as_ref().and_then(|tail| {
            let proof = &tail.proof.as_ref()?.proof;
            let cutoff = reader.manifest.raw_admission_cutoff_at_ms?;
            // Fragments have no row counts. The difference can include
            // already clustered appends, so use it only to size advice.
            let mut candidates = reader.records.len() as u64;
            if !tail.fragments.is_empty() {
                let published = reader.manifest.snapshot_totals.records;
                candidates = candidates.saturating_add(published.saturating_sub(proof.rows));
            }
            (reader.manifest.retired_observations != 0
                && range.start_ms() < cutoff
                && may_span_filter(
                    proof.parts.iter().map(|part| part.pages.len()).sum(),
                    candidates,
                )
                && proof.covers(cutoff))
            .then_some(proof.parts.as_slice())
        });
        if prefix.is_none() && record.is_none() && self.operation_proofs.is_empty() {
            return Ok(());
        }
        profile.stage("chat_proof_hints", || {
            super::super::warm::hint_chat_proofs(
                &reader.root,
                prefix,
                record.filter(|_| cold).unwrap_or_default(),
                if cold { &self.operation_proofs } else { &[] },
            );
            Ok(())
        })
    }
}

impl Proof {
    pub(in crate::review_accelerator) fn probe<'a>(
        root: &Path,
        proofs: impl IntoIterator<Item = &'a Proof>,
        hashes: &[u64],
        mut candidate: impl FnMut(u64) -> Option<()>,
    ) -> Option<()> {
        let mut plan = Plan {
            cache: &CACHE,
            ranges: Vec::new(),
        };
        for proof in proofs {
            // A record proof's parts are disjoint full-hash ranges. The
            // final page bounds the upper end, even on a short last file.
            let start = hashes.partition_point(|hash| *hash < proof.first_hash);
            plan.add(
                &proof.filter.file,
                &proof.pages,
                proof.filter.data_bytes(),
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
        file: &'a str,
        pages: &'a [Page],
        data_bytes: u64,
        mut pending: &'a [u64],
        mut confirm: impl FnMut() -> Option<()>,
        mut candidate: impl FnMut(u64) -> Option<()>,
    ) -> Option<()> {
        let mut confirmed = false;
        let size = usize::try_from(data_bytes).ok()?;
        while let Some(&next) = pending.first() {
            check().ok()?;
            let index = pages.partition_point(|page| page.last < next);
            let Some(page) = pages.get(index) else {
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
                visit(&bytes, wanted, &mut candidate)?;
                continue;
            }
            let end = start + length;
            if let Some(range) = self.ranges.last_mut()
                && range.file == file
                && start >= range.end
                && start - range.end <= MAX_GAP_PAGES * PAGE_BYTES
                && end - range.start <= MAX_READ_PAGES * PAGE_BYTES
            {
                range.pages.push((start - range.start, page, wanted));
                range.end = end;
            } else {
                self.ranges.push(Range {
                    file,
                    start,
                    end,
                    pages: vec![(0, page, wanted)],
                });
            }
        }
        Some(())
    }

    fn run(
        self,
        read: impl Fn(&str, u64, &mut [u8]) -> std::io::Result<()> + Sync,
        mut candidate: impl FnMut(u64) -> Option<()>,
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
                read(range.file, range.start as u64, &mut bytes)?;
                // Verify cold pages on the same bounded readers while the
                // caller searches earlier ranges and fills the shared cache.
                for &(offset, page, _) in &range.pages {
                    let data = &bytes[offset..bytes.len().min(offset + PAGE_BYTES)];
                    if data.is_empty() || blake3::hash(data).to_hex().as_str() != page.checksum {
                        return Err(invalid("invalid review proof page"));
                    }
                }
                emit((range, bytes))
            },
            |(range, bytes)| {
                for &(offset, page, wanted) in &range.pages {
                    check()?;
                    let data = &bytes[offset..bytes.len().min(offset + PAGE_BYTES)];
                    if let Ok(mut cache) = self.cache.try_lock() {
                        cache.insert(&page.checksum, data);
                    }
                    visit(data, wanted, &mut candidate)
                        .ok_or_else(|| invalid("inconclusive review proof"))?;
                }
                Ok(())
            },
        )
        .ok()
    }
}

fn visit(
    bytes: &[u8],
    wanted: &[u64],
    candidate: &mut impl FnMut(u64) -> Option<()>,
) -> Option<()> {
    let (keys, extra) = bytes.as_chunks::<KEY_BYTES>();
    if !extra.is_empty() {
        return None;
    }
    for &hash in wanted {
        // Pages sort the low words in big-endian order. Compare integers
        // directly, but always return the caller's full candidate hash.
        if keys
            .binary_search_by_key(&(hash as u32), |key| u32::from_be_bytes(*key))
            .is_ok()
        {
            candidate(hash)?;
        }
    }
    Some(())
}

#[cfg(test)]
#[path = "review_accelerator_proof_tests.rs"]
mod tests;
