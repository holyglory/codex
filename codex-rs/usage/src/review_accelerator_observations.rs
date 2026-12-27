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
use crate::review_state::invalid;
use crate::review_storage::MAX_PARQUET_FILES;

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

fn pack(path: &Path, source: &Run, sink: &mut ThreadWriter, deadline: Instant) -> Result<()> {
    let bad_input = || invalid("invalid clustered observation columns");
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(File::open(path)?).map_err(|_| bad_input())?;
    if builder.metadata().file_metadata().num_rows() != source.rows as i64 {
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
    let mut declared = source.rows;
    for group in builder.metadata().row_groups() {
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
        }
    }
    if declared != 0 {
        return Err(bad_input());
    }
    let mask = ProjectionMask::leaves(schema, columns);
    let batches = builder
        .with_projection(mask)
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(|_| bad_input())?;
    let mut remaining = source.rows;
    let mut thread = String::new();
    let mut times = Vec::new();
    for batch in batches {
        check()?;
        if Instant::now() >= deadline {
            return Err(invalid("observation block maintenance deferred"));
        }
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
        // A thread can have separate measurement and lifecycle groups.
        // Preserve duplicates and let the existing directory find every group.
        for (id, timestamp) in threads.iter().zip(observed.iter()) {
            let timestamp = timestamp.ok_or_else(bad_input)?;
            if !(source.first..=source.last).contains(&timestamp) {
                return Err(bad_input());
            }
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
    }
    if remaining != 0 {
        return Err(bad_input());
    }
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
        let blocks = Blocks::open(root, thread, runs, &self.observation_times)?;
        // Every selected thread needs every intersecting run, even if a
        // separate operation/measurement checkpoint covers part of it.
        let mut total = 0;
        blocks
            .visit_scope(members, /*covered*/ 0, |_, block| {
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
            .ok()?;
        #[cfg(test)]
        super::tests::INDEXED_OBSERVATIONS.set(Some(total));
        Some(total)
    }
}
