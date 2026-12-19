//! Paged filters for immutable ID sets. A contribution filter proves
//! uniqueness. Operation filters can only exclude absent addresses.
use std::fs::File;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use arrow_array::StringArray;
use duckdb::Connection;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Deserialize;
use serde::Serialize;

use super::Fragment;
use super::Run;
use super::Selection;
use super::storage;
use crate::UsageReader;
use crate::UsageRecord;
use crate::id_hash;
use crate::id_index::ID_HASH_VERSION;
use crate::review_storage::parquet_source;
use crate::storage_file;

const MAX_APPEND_ROWS: usize = 16_384;
const MAX_ID_BYTES: usize = 1_024;
const PAGE_ROWS: usize = 8_192;
const KEY_BYTES: usize = size_of::<u32>();
const PAGE_BYTES: usize = PAGE_ROWS * KEY_BYTES;
// Amortize cold seeks across nearby probes. Read at most 2 MiB at a time
// and never bridge more than 256 KiB of unrequested pages.
const MAX_READ_PAGES: usize = 64;
const MAX_GAP_PAGES: usize = 8;
// Reserve time for the bounded in-memory sort, write and atomic publish.
const SCAN_DEADLINE: Duration = Duration::from_secs(45);

#[derive(Deserialize, Serialize)]
struct Page {
    last: u64,
    checksum: String,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Proof {
    pub(super) through: i64,
    hash_version: u32,
    pub(super) filter: Run,
    pages: Vec<Page>,
}

pub(super) struct Selected {
    proof: Proof,
    append_start: usize,
    _pin: File,
}

/// Read only the identity column, checking the row count from the immutable
/// source descriptor before accepting any negative membership result.
pub(super) fn read_keys(
    root: &Path,
    file: &str,
    rows: u64,
    column: &str,
    started: Instant,
    hashes: &mut Vec<u64>,
) -> Option<()> {
    let input = File::open(root.join("segments").join(file)).ok()?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(input).ok()?;
    if u64::try_from(builder.metadata().file_metadata().num_rows()).ok()? != rows {
        return None;
    }
    let mask = ProjectionMask::columns(builder.parquet_schema(), [column]);
    let batches = builder
        .with_projection(mask)
        .with_batch_size(PAGE_ROWS)
        .build()
        .ok()?;
    let mut remaining = rows;
    for batch in batches {
        if started.elapsed() >= SCAN_DEADLINE {
            return None;
        }
        let batch = batch.ok()?;
        remaining = remaining.checked_sub(batch.num_rows() as u64)?;
        let ids = batch
            .column_by_name(column)?
            .as_any()
            .downcast_ref::<StringArray>()?;
        for id in ids.iter() {
            let id = id?;
            if id.len() > MAX_ID_BYTES {
                return None;
            }
            hashes.push(id_hash(id));
        }
    }
    (remaining == 0).then_some(())
}

impl Proof {
    pub(super) fn covers(&self, cutoff: i64) -> bool {
        self.hash_version == ID_HASH_VERSION
            && self.through >= cutoff
            && self.filter.rows.checked_mul(KEY_BYTES as u64) == Some(self.filter.data_bytes())
            && self.pages.len() as u64 == self.filter.rows.div_ceil(PAGE_ROWS as u64)
            && self
                .pages
                .windows(2)
                .all(|pair| pair[0].last < pair[1].last)
    }

    /// Check all immutable IDs together, including those still in the raw
    /// index. No cutoff or exact-index lookup is needed to prove that these
    /// rows are distinct. A 64-bit collision rejects the proof outright.
    pub(super) fn build(
        writer: &mut storage::Writer<'_>,
        runs: &[Run],
        started: Instant,
    ) -> Option<Self> {
        Self::build_keys(
            writer,
            runs.iter().map(|run| (run.file.as_str(), run.rows)),
            "record_id",
            runs.iter().map(|run| run.first).min()?,
            runs.iter().map(|run| run.last).max()?,
            started,
        )
    }

    pub(super) fn build_keys<'a>(
        writer: &mut storage::Writer<'_>,
        files: impl Iterator<Item = (&'a str, u64)> + Clone,
        column: &str,
        first: i64,
        last: i64,
        started: Instant,
    ) -> Option<Self> {
        let count = files
            .clone()
            .try_fold(0u64, |sum, (_, rows)| sum.checked_add(rows))?;
        // At most twice one output file (256 MiB) for the in-place sort.
        if count == 0 || count > storage::MAX_OUTPUT / KEY_BYTES as u64 || writer.full() {
            return None;
        }
        let mut hashes = Vec::new();
        hashes
            .try_reserve_exact(usize::try_from(count).ok()?)
            .ok()?;
        let mut sources = Vec::new();
        for (file, rows) in files {
            read_keys(writer.root, file, rows, column, started, &mut hashes)?;
            sources.push(file.to_owned());
        }
        hashes.sort_unstable();
        if hashes.windows(2).any(|pair| pair[0] == pair[1]) {
            return None;
        }

        // Route by the full hash. Within each page, retain only the low
        // four bytes. False positives merely require normal winner selection.
        // Each page has an independent digest in the authenticated index so
        // a small journal need not read the entire filter on a cold request.
        let mut pages = Vec::with_capacity(hashes.len().div_ceil(PAGE_ROWS));
        let filter = writer
            .write_run(
                storage::Contents::IdFilter,
                &mut sources,
                count,
                first,
                last,
                |path| {
                    let mut output = storage_file::create_new(path)?;
                    let mut keys = Vec::with_capacity(PAGE_ROWS);
                    for page in hashes.chunks(PAGE_ROWS) {
                        keys.clear();
                        keys.extend(page.iter().map(|hash| (*hash as u32).to_be_bytes()));
                        keys.sort_unstable();
                        let bytes = keys.as_flattened();
                        output.write_all(bytes)?;
                        pages.push(Page {
                            last: page[page.len() - 1],
                            checksum: blake3::hash(bytes).to_hex().to_string(),
                        });
                    }
                    Ok(())
                },
            )
            .ok()?;
        Some(Self {
            // Complete coverage survives admission advances. Appends not
            // stored in this filter narrow that horizon to their earliest
            // timestamp, when they could first leave the exact raw index.
            through: i64::MAX,
            hash_version: ID_HASH_VERSION,
            filter,
            pages,
        })
    }

    pub(super) fn select(
        mut self,
        root: &Path,
        append_start: usize,
        tail: &[Fragment],
    ) -> Option<Selected> {
        for fragment in tail {
            self.through = self.through.min(fragment.min_observed_at_ms);
        }
        let pin = self.filter.pin(root)?;
        Some(Selected {
            proof: self,
            append_start,
            _pin: pin,
        })
    }

    /// Every appended row is still admitted at the reader's cutoff, so
    /// publication and journal reconciliation already cover append-to-append
    /// reuse. Check for reuse of an older ID across the index boundary.
    pub(super) fn excludes_append(
        &self,
        root: &Path,
        db: &Connection,
        files: &[String],
        journal: &[UsageRecord],
    ) -> Option<()> {
        let mut hashes = journal
            .iter()
            .map(|row| id_hash(&row.id))
            .collect::<Vec<_>>();
        if !files.is_empty() {
            let source = parquet_source(root, files).ok()?;
            let limit = MAX_APPEND_ROWS + 1;
            let mut statement = db
                .prepare(&format!(
                    "SELECT CASE WHEN octet_length(encode(record_id)) <= {MAX_ID_BYTES} \
                        THEN record_id END FROM {source} LIMIT {limit}"
                ))
                .ok()?;
            let mut rows = statement.query([]).ok()?;
            while let Some(row) = rows.next().ok()? {
                if hashes.len() >= MAX_APPEND_ROWS {
                    return None;
                }
                hashes.push(id_hash(&row.get::<_, String>(0).ok()?));
            }
        }
        if hashes.is_empty() {
            return Some(());
        }
        hashes.sort_unstable();
        if hashes.windows(2).any(|pair| pair[0] == pair[1]) {
            return None;
        }
        self.probe(root, &hashes, |_| None)
    }

    /// Visit every possible match in a sorted batch. Never accept partial
    /// results when a page is unavailable or its checksum disagrees.
    pub(super) fn probe(
        &self,
        root: &Path,
        hashes: &[u64],
        candidate: impl FnMut(u64) -> Option<()>,
    ) -> Option<()> {
        let mut input = File::open(root.join("segments").join(&self.filter.file)).ok()?;
        probe_pages(
            &self.pages,
            self.filter.data_bytes(),
            hashes,
            |offset, bytes| {
                input.seek(SeekFrom::Start(offset))?;
                input.read_exact(bytes)
            },
            candidate,
        )
    }
}

fn probe_pages(
    pages: &[Page],
    data_bytes: u64,
    mut pending: &[u64],
    mut read: impl FnMut(u64, &mut [u8]) -> std::io::Result<()>,
    mut candidate: impl FnMut(u64) -> Option<()>,
) -> Option<()> {
    let mut buffer = Vec::new();
    let mut batch = Vec::with_capacity(MAX_READ_PAGES);
    while let Some(&next) = pending.first() {
        crate::read_cancel::check().ok()?;
        let first = pages.partition_point(|page| page.last < next);
        if first == pages.len() {
            // All remaining hashes exceed the maximum indexed hash.
            break;
        }
        // Keep the original per-page routing. A short gap can share the
        // read, but its keys must never participate in another page's probe.
        let mut end = 0;
        for (index, page) in pages[first..].iter().take(MAX_READ_PAGES).enumerate() {
            if pending.is_empty() || index > end + MAX_GAP_PAGES {
                break;
            }
            if page.last < pending[0] {
                continue;
            }
            let count = pending.partition_point(|hash| *hash <= page.last);
            batch.push((index, page, &pending[..count]));
            pending = &pending[count..];
            end = index + 1;
        }
        let start = (first * PAGE_BYTES) as u64;
        let size = data_bytes
            .checked_sub(start)?
            .min((end * PAGE_BYTES) as u64) as usize;
        if size > buffer.len() {
            buffer.try_reserve_exact(size - buffer.len()).ok()?;
            buffer.resize(size, 0);
        }
        let range = &mut buffer[..size];
        read(start, range).ok()?;
        for (index, page, wanted) in batch.drain(..) {
            crate::read_cancel::check().ok()?;
            let bytes = range.chunks(PAGE_BYTES).nth(index)?;
            if blake3::hash(bytes).to_hex().as_str() != page.checksum {
                return None;
            }
            let (keys, extra) = bytes.as_chunks::<KEY_BYTES>();
            if !extra.is_empty() {
                return None;
            }
            for &hash in wanted {
                if keys.binary_search(&(hash as u32).to_be_bytes()).is_ok() {
                    candidate(hash)?;
                }
            }
        }
    }
    Some(())
}

/// Check the still-unclustered suffix and the already reconciled journal
/// before ReportQuery takes the selected file vectors. Never use a partial
/// proof to suppress the normal first-write winner selection.
pub(crate) fn exact_record_ids(
    reader: &UsageReader,
    selected: &Selection,
    db: &Connection,
) -> bool {
    let Some(Selected {
        proof,
        append_start,
        ..
    }) = &selected.proof
    else {
        return false;
    };
    let Some(cutoff) = reader.manifest.raw_admission_cutoff_at_ms else {
        return false;
    };
    proof.covers(cutoff)
        && selected
            .contributions
            .get(*append_start..)
            .is_some_and(|files| {
                proof
                    .excludes_append(&reader.root, db, files, &reader.records)
                    .is_some()
            })
}

#[cfg(test)]
#[path = "review_accelerator_proof_tests.rs"]
mod tests;
