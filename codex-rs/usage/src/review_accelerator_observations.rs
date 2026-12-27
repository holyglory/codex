//! Exact record times by thread for recent, immutable contribution runs.
//! Include lifecycle rows as well as measurements. The primary selection,
//! ID proof and append limits are still required before reading these blocks.
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs::File;
use std::path::Path;
use std::time::Instant;

use arrow_array::Int64Array;
use arrow_array::StringArray;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::Index;
use super::Run;
use super::Selection;
use super::blocks::Blocks;
use super::blocks::ThreadWriter;
use super::maintenance::Family;
use super::storage;
use super::storage::Contents;
use super::storage::Writer;
use crate::Result;
use crate::TimeRange;
use crate::read_cancel::check;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_state::invalid;
use crate::review_storage::FOOTER_BUDGET;
use crate::review_storage::MAX_PARQUET_FILES;
use crate::review_storage::segment_path;

// A clipped query can use at most one bounded set of primary runs. Charge
// actual timestamp blocks and their markers, including previously built runs.
const BUDGET: u64 = 128 << 20;
const MAX_BYTES: u64 = 4 << 20;
const BATCH_ROWS: usize = 8192;
const MAX_COLUMN_BYTES: i64 = 32 << 20;

pub(super) fn fits_budget(blocks: &BTreeMap<String, Run>) -> bool {
    blocks.len() <= MAX_PARQUET_FILES
        && blocks
            .values()
            .try_fold(BUDGET, |remaining, run| {
                (run.data_bytes() <= MAX_BYTES).then_some(())?;
                run.charge(remaining)
            })
            .is_some()
}

fn key(source: &Run) -> Result<String> {
    storage::digest(&("thread-observations-v1", source))
}

fn matches_source(block: &Run, source: &Run) -> bool {
    block.rows == source.rows && block.first == source.first && block.last == source.last
}

impl Index {
    pub(super) fn refresh_observation_times(
        &mut self,
        writer: &mut Writer<'_>,
        deadline: Instant,
    ) -> Result<()> {
        // Merges, delayed publication and retention can reorder the runs.
        let mut recent = self.contributions.iter().collect::<Vec<_>>();
        recent.sort_unstable_by_key(|&run| Reverse((run.last, run.first, &run.file)));
        let mut remaining = BUDGET;
        let mut failure = None;
        let mut previous = std::mem::take(&mut self.observation_times);
        for source in recent.into_iter().take(MAX_PARQUET_FILES) {
            let id = key(source)?;
            let run = if let Some(run) = previous.remove(&id)
                && run.data_bytes() <= MAX_BYTES
                && matches_source(&run, source)
                && run
                    .pin_sources(writer.root)
                    .is_some_and(|(_pin, sources)| sources == [source.file.as_str()])
            {
                run
            } else {
                // Reserve one worst-case output before starting a new file.
                // Do not repeatedly build and discard the first over-budget run.
                if failure.is_some()
                    || writer.full()
                    || Instant::now() >= deadline
                    || source.rows > Family::Contributions.max_rows()
                    || remaining.saturating_sub(MAX_BYTES)
                        < serde_json::to_vec(&[&source.file])?.len() as u64
                {
                    continue;
                }
                check()?;
                let input = writer.root.join("segments").join(&source.file);
                match writer.write_run(
                    Contents::Blocks,
                    &mut [source.file.clone()],
                    source.rows,
                    source.first,
                    source.last,
                    |path| {
                        ThreadWriter::write_bounded(path, MAX_BYTES, |sink| {
                            pack(&input, source, sink, deadline)
                        })
                    },
                ) {
                    Ok(run) => run,
                    Err(error) => {
                        // Keep valid older blocks if a new copy was interrupted.
                        failure = Some(error);
                        continue;
                    }
                }
            };
            let Some(left) = run.charge(remaining) else {
                break;
            };
            remaining = left;
            self.observation_times.insert(id, run);
        }
        failure.map_or(Ok(()), Err)
    }
}

enum Rows {
    Indexed(u64),
    Append { remaining: u64 },
}

/// Read the same two typed columns for an indexed run and for the bounded
/// append. Validate every group and the entire row count before accepting it.
fn visit_times(
    input: File,
    expected: Rows,
    mut visit: impl FnMut(&StringArray, &Int64Array) -> Result<()>,
) -> Result<u64> {
    let bad_input = || invalid("invalid clustered observation columns");
    let builder = ParquetRecordBatchReaderBuilder::try_new(input).map_err(|_| bad_input())?;
    let rows =
        u64::try_from(builder.metadata().file_metadata().num_rows()).map_err(|_| bad_input())?;
    let valid = match expected {
        Rows::Indexed(count) => rows == count,
        Rows::Append { remaining } => (1..=remaining).contains(&rows),
    };
    if !valid {
        return Err(bad_input());
    }
    let schema = builder.parquet_schema();
    let columns = schema
        .columns()
        .iter()
        .enumerate()
        .filter_map(|(index, column)| {
            let path = column.path().parts();
            (path == ["thread_id"] || path == ["observed_at_ms"]).then_some(index)
        })
        .collect::<Vec<_>>();
    if columns.len() != 2 {
        return Err(bad_input());
    }
    let mut declared = rows;
    let mut batch_rows = BATCH_ROWS;
    for group in builder.metadata().row_groups() {
        check()?;
        declared = declared
            .checked_sub(u64::try_from(group.num_rows()).map_err(|_| bad_input())?)
            .ok_or_else(bad_input)?;
        for &index in &columns {
            let column = group.columns().get(index).ok_or_else(bad_input)?;
            if column.num_values() != group.num_rows()
                || !(0..=MAX_COLUMN_BYTES).contains(&column.uncompressed_size())
                || !(0..=MAX_COLUMN_BYTES).contains(&column.compressed_size())
            {
                return Err(bad_input());
            }
            if matches!(expected, Rows::Append { .. })
                && schema.column(index).path().parts() == ["thread_id"]
            {
                // A tiny dictionary can repeat its longest label for every
                // row. Bound the expanded string batch before decoding.
                let bytes = column.uncompressed_size().max(1);
                batch_rows = batch_rows.min((MAX_COLUMN_BYTES / bytes) as usize);
            }
        }
    }
    if declared != 0 {
        return Err(bad_input());
    }
    let mask = ProjectionMask::leaves(schema, columns);
    let batches = builder
        .with_projection(mask)
        .with_batch_size(batch_rows)
        .build()
        .map_err(|_| bad_input())?;
    let mut remaining = rows;
    for batch in batches {
        check()?;
        let batch = batch.map_err(|_| bad_input())?;
        remaining = remaining
            .checked_sub(batch.num_rows() as u64)
            .ok_or_else(bad_input)?;
        let threads = batch
            .column_by_name("thread_id")
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .ok_or_else(bad_input)?;
        let observed = batch
            .column_by_name("observed_at_ms")
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(bad_input)?;
        visit(threads, observed)?;
    }
    if remaining != 0 {
        return Err(bad_input());
    }
    Ok(rows)
}

fn pack(path: &Path, source: &Run, sink: &mut ThreadWriter, deadline: Instant) -> Result<()> {
    let mut thread = String::new();
    let mut times = Vec::new();
    visit_times(
        File::open(path)?,
        Rows::Indexed(source.rows),
        |threads, observed| {
            if Instant::now() >= deadline {
                return Err(invalid("observation block maintenance deferred"));
            }
            // A thread can have separate measurement and lifecycle groups.
            // Preserve duplicates and let the existing directory find every group.
            for (id, timestamp) in threads.iter().zip(observed.iter()) {
                let timestamp = timestamp
                    .filter(|at| (source.first..=source.last).contains(at))
                    .ok_or_else(|| invalid("invalid clustered observation columns"))?;
                let Some(id) = id else { continue };
                if thread != id {
                    if !times.is_empty() {
                        sink.append(&thread, &times)?;
                        times.clear();
                    }
                    id.clone_into(&mut thread);
                }
                times.extend_from_slice(&timestamp.to_le_bytes());
            }
            Ok(())
        },
    )?;
    if !times.is_empty() {
        sink.append(&thread, &times)?;
    }
    Ok(())
}

pub(super) fn select(
    sources: &[Run],
    mut available: BTreeMap<String, Run>,
) -> BTreeMap<String, Run> {
    let mut selected = BTreeMap::new();
    if sources.len() > available.len() || !fits_budget(&available) {
        return selected;
    }
    for source in sources {
        let Some(block) = key(source)
            .ok()
            .and_then(|id| available.remove(&id))
            .filter(|block| matches_source(block, source))
        else {
            return BTreeMap::new();
        };
        selected.insert(source.file.clone(), block);
    }
    selected
}

impl Selection {
    /// Validate the complete unpruned append, even if a historical window
    /// selects none of it. Only explicit chat sets have this exact predicate.
    pub(crate) fn count_tree_append(
        &self,
        root: &Path,
        range: TimeRange,
        members: &BTreeSet<String>,
    ) -> Option<u64> {
        let tail = &self.contribution_tail.as_ref()?.fragments;
        let mut bytes = FOOTER_BUDGET;
        let mut remaining = REVIEW_PARTITION_SIZE;
        let mut matched = 0;
        for fragment in tail {
            check().ok()?;
            let input = File::open(segment_path(root, &fragment.file).ok()?).ok()?;
            bytes = bytes.checked_sub(input.metadata().ok()?.len())?;
            let bounds = fragment.min_observed_at_ms..=fragment.max_observed_at_ms;
            let rows = visit_times(input, Rows::Append { remaining }, |threads, observed| {
                for (id, time) in threads.iter().zip(observed.iter()) {
                    let at = time
                        .filter(|time| bounds.contains(time))
                        .ok_or_else(|| invalid("invalid append observation time"))?;
                    if range.contains_millis(at) && id.is_some_and(|id| members.contains(id)) {
                        matched += 1;
                    }
                }
                Ok(())
            })
            .ok()?;
            remaining -= rows;
        }
        Some(matched)
    }

    pub(crate) fn count_observations(
        &self,
        root: &Path,
        range: TimeRange,
        thread: &str,
        members: Option<&BTreeSet<String>>,
        runs: &[String],
    ) -> Option<u64> {
        if runs.len() != self.observation_times.len() {
            return None;
        }
        let profile = crate::report::ReportProfile::preparation();
        let blocks = profile
            .stage("timestamp_pins", || {
                Ok(Blocks::open(root, thread, runs, &self.observation_times))
            })
            .ok()??;
        // Every selected thread needs every intersecting run, even if a
        // separate operation/measurement checkpoint covers part of it.
        let mut total = 0;
        profile
            .stage("timestamp_blocks", || {
                blocks.visit_scope(members, /*covered*/ 0, |_, block| {
                    let (times, remainder) = block.as_chunks::<8>();
                    if !remainder.is_empty() {
                        return Err(invalid("invalid observation block"));
                    }
                    for batch in times.chunks(BATCH_ROWS) {
                        check()?;
                        total += batch
                            .iter()
                            .filter(|time| range.contains_millis(i64::from_le_bytes(**time)))
                            .count() as u64;
                    }
                    Ok(())
                })
            })
            .ok()?;
        #[cfg(test)]
        super::tests::INDEXED_OBSERVATIONS.set(Some(total));
        Some(total)
    }
}
