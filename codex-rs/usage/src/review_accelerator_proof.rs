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
use super::Pin;
use super::Run;
use super::Selection;
use super::blocks::read_ordered;
use super::pins;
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
// Global uniqueness is checked before splitting the sorted keys. Bound
// the sort independently of the size of one immutable output file.
const MAX_SORT_ROWS: u64 = (512 << 20) / size_of::<u64>() as u64;
// Reserve time for the bounded in-memory sort, write and atomic publish.
pub(super) const SCAN_BUDGET: Duration = Duration::from_secs(45);

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Ids {
    Record,
    Operation,
}

impl Ids {
    const fn columns(self) -> usize {
        match self {
            Self::Record => 2,
            Self::Operation => 1,
        }
    }

    pub(super) const fn part_rows(self) -> usize {
        storage::MAX_OUTPUT as usize / (self.columns() * KEY_BYTES)
    }

    pub(super) fn column_bytes(self, run: &Run) -> u64 {
        run.data_bytes() / self.columns() as u64
    }
}

#[derive(Clone, Deserialize, Serialize)]
struct Page {
    last: u64,
    checksum: String,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Proof {
    hash_version: u32,
    first_hash: u64,
    pub(super) filter: Run,
    pages: Vec<Page>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct RecordProof {
    pub(super) through: i64,
    rows: u64,
    pub(super) parts: Vec<Proof>,
}

pub(super) struct Selected {
    proof: RecordProof,
    _pins: Vec<Pin>,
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
    pub(super) fn valid(&self, ids: Ids) -> bool {
        // The caller supplies the required layout. A compact operation
        // filter can never authorize a record count, even after restart.
        let rows = self.filter.rows;
        if self.hash_version != ID_HASH_VERSION
            || !(1..=ids.part_rows() as u64).contains(&rows)
            || rows * (ids.columns() * KEY_BYTES) as u64 != self.filter.data_bytes()
        {
            return false;
        }
        let count = (rows as usize).div_ceil(PAGE_ROWS);
        if self.pages.len() != count * ids.columns() {
            return false;
        }
        let (low, high) = self.pages.split_at(count);
        self.first_hash <= low[0].last
            && low.windows(2).all(|pair| pair[0].last < pair[1].last)
            && low.iter().zip(high).all(|(a, b)| a.last == b.last)
    }

    /// Check all immutable IDs together, including those still in the raw
    /// index. A 64-bit collision anywhere rejects the entire proof.
    pub(super) fn build_keys<'a>(
        writer: &mut storage::Writer<'_>,
        files: impl Iterator<Item = (&'a str, u64)> + Clone,
        ids: Ids,
        first: i64,
        last: i64,
        deadline: Instant,
        part_rows: usize,
    ) -> Option<Vec<Self>> {
        let count = files
            .clone()
            .try_fold(0u64, |sum, (_, rows)| sum.checked_add(rows))?;
        if !(1..=MAX_SORT_ROWS).contains(&count)
            || !(1..=ids.part_rows()).contains(&part_rows)
            || !writer.can_stage(count.div_ceil(part_rows as u64))
        {
            return None;
        }
        let mut hashes = Vec::new();
        hashes
            .try_reserve_exact(usize::try_from(count).ok()?)
            .ok()?;
        let column = match ids {
            Ids::Record => "record_id",
            Ids::Operation => "operation_id",
        };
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

        let mut parts = Vec::new();
        for part in hashes.chunks_mut(part_rows) {
            check().ok()?;
            parts.push(Self::write_part(
                writer,
                &mut sources,
                ids,
                part,
                first,
                last,
            )?);
        }
        Some(parts)
    }

    fn write_part(
        writer: &mut storage::Writer<'_>,
        sources: &mut [String],
        ids: Ids,
        hashes: &mut [u64],
        first: i64,
        last: i64,
    ) -> Option<Self> {
        // Route by full hash, then sort each page by (low, high) in the
        // existing sort buffer. Keep the low column contiguous for sparse
        // probes. Only record IDs need a second, aligned column to resolve
        // a low-word hit without falling back to global winner selection.
        let first_hash = *hashes.first()?;
        let count = hashes.len().div_ceil(PAGE_ROWS);
        let mut pages: Vec<Page> = Vec::with_capacity(count * ids.columns());
        let filter = writer
            .write_run(
                storage::Contents::IdFilter,
                sources,
                hashes.len() as u64,
                first,
                last,
                |path| {
                    let mut output = storage_file::create_new(path)?;
                    let mut keys = Vec::with_capacity(PAGE_ROWS);
                    for column in 0..ids.columns() {
                        for (index, page) in hashes.chunks_mut(PAGE_ROWS).enumerate() {
                            check()?;
                            let last = if column == 0 {
                                let last = page[page.len() - 1];
                                page.sort_unstable_by_key(|hash| hash.rotate_left(32));
                                last
                            } else {
                                pages[index].last
                            };
                            keys.clear();
                            keys.extend(
                                page.iter()
                                    .map(|hash| ((*hash >> (32 * column)) as u32).to_be_bytes()),
                            );
                            let bytes = keys.as_flattened();
                            output.write_all(bytes)?;
                            pages.push(Page {
                                last,
                                checksum: blake3::hash(bytes).to_hex().to_string(),
                            });
                        }
                    }
                    Ok(())
                },
            )
            .ok()?;
        Some(Self {
            hash_version: ID_HASH_VERSION,
            first_hash,
            filter,
            pages,
        })
    }
}

impl RecordProof {
    pub(super) fn build(
        writer: &mut storage::Writer<'_>,
        runs: &[Run],
        started: Instant,
        part_rows: usize,
    ) -> Option<Self> {
        let parts = Proof::build_keys(
            writer,
            runs.iter().map(|run| (run.file.as_str(), run.rows)),
            Ids::Record,
            runs.iter().map(|run| run.first).min()?,
            runs.iter().map(|run| run.last).max()?,
            started + SCAN_BUDGET,
            part_rows,
        )?;
        Some(Self {
            // Appends outside the filter narrow the horizon to the earliest
            // timestamp at which they could leave the exact raw index.
            through: i64::MAX,
            rows: runs.iter().map(|run| run.rows).sum(),
            parts,
        })
    }

    pub(super) fn covers(&self, cutoff: i64) -> bool {
        self.through >= cutoff
            && (1..=MAX_SORT_ROWS).contains(&self.rows)
            && self.parts.iter().all(|part| part.valid(Ids::Record))
            && self
                .parts
                .iter()
                .try_fold(self.rows, |left, part| left.checked_sub(part.filter.rows))
                == Some(0)
            && self.parts.windows(2).all(|pair| {
                pair[0]
                    .pages
                    .last()
                    .is_some_and(|page| page.last < pair[1].first_hash)
            })
    }

    pub(super) fn select(mut self, root: &Path, tail: &[Fragment]) -> Option<Selected> {
        for fragment in tail {
            self.through = self.through.min(fragment.min_observed_at_ms);
        }
        let pins = self
            .parts
            .iter()
            .map(|part| pins::share(part.filter.pin(root)?))
            .collect::<Option<_>>()?;
        Some(Selected {
            proof: self,
            _pins: pins,
        })
    }

    /// Every appended row is still admitted at the reader's cutoff, so
    /// publication and journal reconciliation already cover append-to-append
    /// reuse. Check for reuse of an older ID across the index boundary.
    pub(super) fn excludes_append<'a>(
        &self,
        root: &Path,
        files: impl IntoIterator<Item = &'a String>,
        journal: &[UsageRecord],
    ) -> Option<()> {
        let mut hashes = journal
            .iter()
            .map(|row| id_hash(&row.id))
            .collect::<Vec<_>>();
        let profile = ReportProfile::preparation();
        let sources = files
            .into_iter()
            .map(|file| (file.as_str(), KeyRows::Append))
            .collect::<Vec<_>>();
        if !sources.is_empty() {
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
                Ok(Proof::probe(
                    root,
                    Ids::Record,
                    &self.parts,
                    &hashes,
                    |_| None,
                ))
            })
            .ok()?
    }
}

/// Check the entire unclustered append and the reconciled journal. Even a
/// wholly excluded fragment can reuse a historical ID, invalidating a count
/// derived from lifetime totals. Never rely on the time-pruned query files.
pub(crate) fn exact_record_ids(reader: &UsageReader, selected: &Selection) -> bool {
    let Some(tail) = &selected.contribution_tail else {
        return false;
    };
    let Some(Selected { proof, .. }) = &tail.proof else {
        return false;
    };
    let Some(cutoff) = reader.manifest.raw_admission_cutoff_at_ms else {
        return false;
    };
    proof.covers(cutoff)
        && proof
            .excludes_append(
                &reader.root,
                tail.fragments.iter().map(|fragment| &fragment.file),
                &reader.records,
            )
            .is_some()
}
