//! Paged filters for immutable ID sets. A contribution filter proves
//! uniqueness. Operation filters can only exclude absent addresses.
use std::fs::File;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use arrow_array::StringArray;
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::ChunkReader;
use serde::Deserialize;
use serde::Serialize;

use super::Fragment;
use super::Run;
use super::Selection;
use super::blocks::read_ordered;
use super::storage;
use crate::Result;
use crate::UsageReader;
use crate::UsageRecord;
use crate::id_hash;
use crate::id_index::ID_HASH_VERSION;
use crate::read_cancel::check;
use crate::report::ReportProfile;
use crate::review_state::invalid;
use crate::review_storage::segment_path;
use crate::storage_file;

#[path = "review_accelerator_proof_io.rs"]
mod probe_io;

const MAX_APPEND_ROWS: usize = 16_384;
const MAX_ID_BYTES: usize = 1_024;
const SMALL_FILE_BYTES: u64 = 256 << 10;
const MAX_TAIL_FILE_BYTES: u64 = 32 << 20;
const MAX_KEY_GROUP_BYTES: i64 = 32 << 20;
const PAGE_ROWS: usize = 8_192;
const KEY_BYTES: usize = size_of::<u32>();
const PAGE_BYTES: usize = PAGE_ROWS * KEY_BYTES;
// Reserve time for the bounded in-memory sort, write and atomic publish.
pub(super) const SCAN_BUDGET: Duration = Duration::from_secs(45);

#[derive(Clone, Deserialize, Serialize)]
struct Page {
    last: u64,
    checksum: String,
}

#[derive(Clone, Deserialize, Serialize)]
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

#[derive(Clone, Copy)]
pub(super) enum KeyRows {
    Exact(u64),
    Append,
}

/// Decode only the ID column. The append descriptor has no per-file count,
/// so check every footer against the row budget and every batch against it.
fn read_keys(
    input: impl ChunkReader + 'static,
    rows: KeyRows,
    column: &str,
    deadline: Instant,
    hashes: &mut Vec<u64>,
) -> Option<()> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(input).ok()?;
    let count = u64::try_from(builder.metadata().file_metadata().num_rows()).ok()?;
    let valid = match rows {
        KeyRows::Exact(expected) => count == expected,
        KeyRows::Append => count <= MAX_APPEND_ROWS as u64,
    };
    if !valid || count == 0 {
        return None;
    }
    let schema = builder.parquet_schema();
    let mut columns = schema
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.path().parts() == [column]);
    let (index, _) = columns.next()?;
    if columns.next().is_some() {
        return None;
    }
    let mut declared = count;
    for group in builder.metadata().row_groups() {
        declared = declared.checked_sub(u64::try_from(group.num_rows()).ok()?)?;
        let chunk = group.columns().get(index)?;
        if chunk.num_values() != group.num_rows()
            || !(0..=MAX_KEY_GROUP_BYTES).contains(&chunk.uncompressed_size())
            || !(0..=MAX_KEY_GROUP_BYTES).contains(&chunk.compressed_size())
        {
            return None;
        }
    }
    if declared != 0 {
        return None;
    }
    let mask = ProjectionMask::leaves(schema, [index]);
    let batches = builder
        .with_projection(mask)
        .with_batch_size(PAGE_ROWS)
        .build()
        .ok()?;
    let mut remaining = count;
    for batch in batches {
        check().ok()?;
        if Instant::now() >= deadline {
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

/// Read tiny publications in one pass instead of seeking separately for
/// their footer and key column. Larger files use a projected file reader.
/// Only a complete, bounded batch can establish absence.
pub(super) fn read_tail(
    root: &Path,
    files: &[(&str, KeyRows)],
    column: &str,
    limit: usize,
    hashes: &mut Vec<u64>,
) -> Result<()> {
    let deadline = Instant::now() + SCAN_BUDGET;
    let initial = hashes.len();
    let result = read_ordered(
        files,
        |&(file, rows), emit| {
            if let KeyRows::Exact(count) = rows
                && count > limit as u64
            {
                return Err(invalid("review key source exceeds the row budget"));
            }
            let mut input = File::open(segment_path(root, file)?)?;
            let size = input.metadata()?.len();
            if !(1..=MAX_TAIL_FILE_BYTES).contains(&size) {
                return Err(invalid("review key source exceeds the tail budget"));
            }
            let mut keys = Vec::new();
            if size <= SMALL_FILE_BYTES {
                let mut bytes = vec![0; size as usize];
                input.read_exact(&mut bytes)?;
                read_keys(Bytes::from(bytes), rows, column, deadline, &mut keys)
            } else {
                read_keys(input, rows, column, deadline, &mut keys)
            }
            .ok_or_else(|| invalid("incomplete review key source"))?;
            emit(keys)
        },
        |keys| {
            if hashes.len().saturating_add(keys.len()) > limit {
                return Err(invalid("review key count exceeds the tail budget"));
            }
            hashes.extend(keys);
            Ok(())
        },
    );
    if result.is_err() {
        hashes.truncate(initial);
    }
    result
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
            started + SCAN_BUDGET,
        )
    }

    pub(super) fn build_keys<'a>(
        writer: &mut storage::Writer<'_>,
        files: impl Iterator<Item = (&'a str, u64)> + Clone,
        column: &str,
        first: i64,
        last: i64,
        deadline: Instant,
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
            check().ok()?;
            if Instant::now() >= deadline {
                return None;
            }
            let input = File::open(segment_path(writer.root, file).ok()?).ok()?;
            read_keys(input, KeyRows::Exact(rows), column, deadline, &mut hashes)?;
            sources.push(file.to_owned());
        }
        hashes.sort_unstable();
        check().ok()?;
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
        files: &[String],
        journal: &[UsageRecord],
    ) -> Option<()> {
        let mut hashes = journal
            .iter()
            .map(|row| id_hash(&row.id))
            .collect::<Vec<_>>();
        let profile = ReportProfile::preparation();
        if !files.is_empty() {
            let sources = files
                .iter()
                .map(|file| (file.as_str(), KeyRows::Append))
                .collect::<Vec<_>>();
            profile
                .stage("record_id_tail", || {
                    read_tail(root, &sources, "record_id", MAX_APPEND_ROWS, &mut hashes)
                })
                .ok()?;
        }
        if hashes.is_empty() {
            return Some(());
        }
        hashes.sort_unstable();
        if hashes.windows(2).any(|pair| pair[0] == pair[1]) {
            return None;
        }
        profile
            .stage("record_id_proof", || {
                Ok(Self::probe(root, [self], &hashes, |_| None))
            })
            .ok()?
    }
}

/// Check the still-unclustered suffix and the already reconciled journal
/// before ReportQuery takes the selected file vectors. Never use a partial
/// proof to suppress the normal first-write winner selection.
pub(crate) fn exact_record_ids(reader: &UsageReader, selected: &Selection) -> bool {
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
                    .excludes_append(&reader.root, files, &reader.records)
                    .is_some()
            })
}
