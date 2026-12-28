use std::collections::HashSet;
use std::fs::File;
use std::path::Path;
use std::time::Duration;
use std::time::Instant;

use duckdb::Connection;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::Fragment;
use super::Index;
use super::Prefix;
use super::Run;
use super::proof::Ids;
use super::proof::RecordProof;
use super::storage;
use super::storage::Writer;
use crate::Result;
use crate::StorageError;
use crate::duckdb_connection::ReadBudget;
use crate::metadata_pages;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_state::invalid;
use crate::review_storage::MAX_PARQUET_FILES;
use crate::review_storage::parquet_source;
use crate::review_storage::query_error;
use crate::review_storage::quoted;
use crate::review_storage::segment_path;

// Leave room for the final bounded sort and checkpoint before worker expiry.
const PASS: Duration = Duration::from_secs(30);
const MAX_INPUT_BYTES: u64 = 64 << 20;
const MAX_SOURCES: usize = 1 << 16;
const FAN_IN: usize = 8;
const MEDIUM_FAN_IN: usize = 4;
const MEDIUM_THRESHOLD: usize = MAX_PARQUET_FILES * 3 / 4;

impl Run {
    pub(super) fn small(&self, family: Family) -> bool {
        self.fits_share(family, FAN_IN)
    }

    fn fits_share(&self, family: Family, fan_in: usize) -> bool {
        self.rows <= family.max_rows() / fan_in as u64
            && self.data_bytes() <= family.batch_bytes() / fan_in as u64
            && self.source_count <= MAX_SOURCES / fan_in
    }
}

fn merge_inputs(runs: &[Run], family: Family) -> Option<Vec<&Run>> {
    let mut small: Vec<_> = runs.iter().filter(|run| run.small(family)).collect();
    if small.len() >= FAN_IN {
        small.sort_unstable_by_key(|run| (run.rows, run.data_bytes()));
        small.truncate(FAN_IN);
        return Some(small);
    }
    // Appends just above an eighth of a batch can otherwise accumulate
    // past the single-query file limit. Leave the trailing small runs for
    // their own fan-in and fold the oldest eligible medium runs together.
    if runs.len() < MEDIUM_THRESHOLD {
        return None;
    }
    let medium: Vec<_> = runs
        .iter()
        .filter(|run| !run.small(family) && run.fits_share(family, MEDIUM_FAN_IN))
        .take(MEDIUM_FAN_IN)
        .collect();
    (medium.len() == MEDIUM_FAN_IN).then_some(medium)
}

struct Input {
    file: String,
    sources: Vec<String>,
    rows: Option<u64>,
    first: i64,
    last: i64,
}

fn contributions(root: &Path, tail: &[Fragment]) -> Vec<Input> {
    let mut inputs = Vec::new();
    let raw = if tail.len() >= crate::review_compaction::MIN_FRAGMENTS {
        crate::review_compaction::visit_inputs(root, tail, |file, sources, rows, first, last| {
            inputs.push(Input {
                file: file.into(),
                sources: sources.to_vec(),
                rows: Some(rows),
                first,
                last,
            });
        })
    } else {
        tail.iter().collect()
    };
    inputs.sort_by_key(|input| input.first);
    inputs.extend(raw.into_iter().map(|fragment| Input {
        file: fragment.file.clone(),
        sources: vec![fragment.file.clone()],
        rows: None,
        first: fragment.min_observed_at_ms,
        last: fragment.max_observed_at_ms,
    }));
    inputs
}

pub(super) fn rows(path: &Path) -> Result<u64> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)
        .map_err(|error| StorageError::Columnar(error.to_string()))?;
    u64::try_from(reader.metadata().file_metadata().num_rows())
        .map_err(|_| invalid("negative clustered review row count"))
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Family {
    Operations,
    Contributions,
}

impl Family {
    // Wide contribution sorts can exhaust the 3 GiB pool well before the
    // compressed file limit. Four full 65,536-row compactions fit in a run
    // when bytes allow. An indivisible larger file is read alone.
    pub(super) fn max_rows(self) -> u64 {
        match self {
            Self::Operations => 1 << 20,
            Self::Contributions => 1 << 18,
        }
    }

    fn batch_bytes(self) -> u64 {
        match self {
            Self::Operations => MAX_INPUT_BYTES,
            Self::Contributions => 32 << 20,
        }
    }

    fn runs(self, index: &mut Index) -> &mut Vec<Run> {
        match self {
            Self::Operations => &mut index.operations,
            Self::Contributions => &mut index.contributions,
        }
    }
}

#[derive(Default)]
struct Batch {
    files: Vec<String>,
    sources: Vec<String>,
    rows: u64,
    bytes: u64,
    first: i64,
    last: i64,
}

enum Publication {
    EachRun,
    OnCompletion { staged: usize },
}

struct Builder<'a> {
    writer: Writer<'a>,
    index: Index,
    connection: Option<Connection>,
    started: Instant,
    covered: HashSet<String>,
    publication: Publication,
}

impl Builder<'_> {
    fn checkpoint(&mut self) -> Result<()> {
        if matches!(self.publication, Publication::OnCompletion { staged: 1.. }) {
            self.writer.publish(&mut self.index)?;
        }
        Ok(())
    }

    fn flush(&mut self, family: Family, mut batch: Batch) -> Result<()> {
        let connection = match self.connection.as_ref() {
            Some(connection) => connection,
            None => {
                let connection = crate::duckdb_connection::open_read_in_memory(ReadBudget::Report)
                    .map_err(query_error)?;
                connection
                    .execute_batch("SET memory_limit='3GiB'")
                    .map_err(query_error)?;
                self.connection.insert(connection)
            }
        };
        crate::duckdb_connection::reset_external_file_cache(connection)?;
        let runs = family.runs(&mut self.index);
        let coalescing = batch
            .files
            .iter()
            .all(|file| runs.iter().any(|old| &old.file == file));
        let root = self.writer.root;
        let ordered = match family {
            Family::Operations => {
                // Normalize optional fields once. Every run in this index
                // then has the same typed columns, including older inputs.
                let columns =
                    crate::report_query::sql_columns(crate::review_storage::OPERATION_COLUMNS);
                let source = crate::reader_query::parquet_source(
                    &root.join("segments"),
                    &batch.files,
                    &columns,
                )?;
                format!("SELECT * FROM ({source}) ORDER BY thread_id, started_at_ms")
            }
            Family::Contributions if coalescing => {
                let source = parquet_source(root, &batch.files)?;
                format!(
                    "SELECT * FROM {source} ORDER BY has_measurement DESC, thread_id, observed_at_ms"
                )
            }
            Family::Contributions => {
                let columns =
                    crate::report_query::sql_columns(crate::review_storage::CONTRIBUTION_COLUMNS);
                let source = crate::reader_query::parquet_source(
                    &root.join("segments"),
                    &batch.files,
                    &columns,
                )?;
                crate::report_metrics::clustered_measurements(&source)
            }
        };
        let files = batch.files.len();
        let sources = batch.sources.len();
        let count = batch.rows;
        let bytes = batch.bytes;
        tracing::debug!(
            ?family,
            coalescing,
            files,
            sources,
            rows = count,
            bytes,
            "sorting review batch"
        );
        let run = self.writer.write_run(
            storage::Contents::Parquet,
            &mut batch.sources,
            batch.rows,
            batch.first,
            batch.last,
            |path| {
                let dest = quoted(&path.to_string_lossy());
                let sql = format!(
                    "COPY ({ordered}) \
                     TO {dest} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)"
                );
                connection.execute_batch(&sql).map_err(|error| {
                    StorageError::Columnar(format!(
                        "clustered review {family:?} sort failed (coalescing={coalescing}, \
                         files={files}, sources={sources}, rows={count}, bytes={bytes}): {error}"
                    ))
                })?;
                if rows(path)? != batch.rows {
                    return Err(invalid("clustered review input count mismatch"));
                }
                Ok(())
            },
        )?;
        // A pure merge preserves both ID and page coverage, even when a
        // long pass checkpoints before refreshing the optional copies.
        if matches!(family, Family::Contributions) && !coalescing {
            if let Some(proof) = &mut self.index.proof {
                proof.through = proof.through.min(run.first);
                if proof
                    .excludes_append(self.writer.root, std::slice::from_ref(&run.file), &[])
                    .is_none()
                {
                    self.index.proof = None;
                }
            }
            self.covered.extend(batch.sources);
            self.index.prefix = None;
        }
        let runs = family.runs(&mut self.index);
        if coalescing {
            // Replace at the first input so a stable run cannot move
            // behind the small, still changing suffix of a chat prefix.
            let first = runs
                .iter()
                .position(|old| batch.files.contains(&old.file))
                .ok_or_else(|| invalid("missing clustered review merge inputs"))?;
            runs.retain(|old| !batch.files.contains(&old.file));
            runs.insert(first, run);
        } else {
            runs.push(run);
        }
        // A normal append still needs its page prefix, typed supplements
        // and blocks. Keep the previous complete generation visible while
        // building those. Bound the work at risk on a long catch-up pass.
        if let Publication::OnCompletion { staged } = &mut self.publication {
            *staged += 1;
            if *staged < FAN_IN && !self.writer.full() {
                return Ok(());
            }
            self.publication = Publication::EachRun;
        }
        self.writer.publish(&mut self.index)
    }

    fn coalesce(&mut self, family: Family) -> Result<bool> {
        while !self.writer.full() {
            let Some(inputs) = merge_inputs(family.runs(&mut self.index), family) else {
                break;
            };
            if self.started.elapsed() >= PASS {
                return Ok(true);
            }
            let mut merged = Batch {
                first: i64::MAX,
                last: i64::MIN,
                ..Default::default()
            };
            for run in inputs {
                merged.files.push(run.file.clone());
                merged.sources.extend(run.sources(self.writer.root)?);
                merged.rows += run.rows;
                merged.bytes += run.data_bytes();
                merged.first = merged.first.min(run.first);
                merged.last = merged.last.max(run.last);
            }
            if self.started.elapsed() >= PASS {
                return Ok(true);
            }
            self.flush(family, merged)?;
        }
        Ok(false)
    }

    fn build(&mut self, family: Family, inputs: Vec<Input>) -> Result<bool> {
        if self.coalesce(family)? {
            return Ok(true);
        }
        if inputs.len() < FAN_IN && inputs.iter().all(|input| input.sources.len() == 1) {
            return Ok(false);
        }
        let mut batch = Batch::default();
        for input in inputs {
            if self.started.elapsed() >= PASS || self.writer.full() {
                return Ok(!self.writer.full());
            }
            let path = segment_path(self.writer.root, &input.file)?;
            let bytes = storage::regular(&path)?.len();
            if bytes > MAX_INPUT_BYTES || input.sources.len() > MAX_SOURCES {
                continue;
            }
            let count = match input.rows {
                Some(count) => count,
                None => rows(&path)?,
            };
            if count == 0 || count > family.max_rows() {
                continue;
            }
            if batch.files.len() >= MAX_PARQUET_FILES
                || batch.rows + count > family.max_rows()
                || batch.bytes + bytes > family.batch_bytes()
                || batch.sources.len() + input.sources.len() > MAX_SOURCES
            {
                if batch.sources.len() > 1 {
                    self.flush(family, batch)?;
                    if self.coalesce(family)? {
                        return Ok(true);
                    }
                }
                batch = Batch::default();
            }
            if batch.files.is_empty() {
                batch.first = input.first;
                batch.last = input.last;
            }
            batch.first = batch.first.min(input.first);
            batch.last = batch.last.max(input.last);
            batch.files.push(input.file);
            batch.sources.extend(input.sources);
            batch.rows += count;
            batch.bytes += bytes;
        }
        if batch.sources.len() >= FAN_IN && !self.writer.full() {
            self.flush(family, batch)?;
        }
        self.coalesce(family)
    }
}

/// One bounded pass. Pages can advance while sorting: readers validate the
/// resulting prefix against their own pinned generation before substitution.
pub(crate) fn maintain(root: &Path) -> Result<bool> {
    let started = Instant::now();
    let Some(mut writer) = Writer::acquire(root)? else {
        return Ok(false);
    };
    let mut index = storage::load(root).unwrap_or_default();
    writer.sweep(&index)?;
    let (mut pin, manifest, raw_pages) = metadata_pages::RawPages::open(root)?;
    drop(raw_pages);
    let Some(file) = manifest.value.review_projection_file.as_deref() else {
        if !index.operations.is_empty()
            || !index.contributions.is_empty()
            || !index.operation_proofs.is_empty()
            || !index.measurements.is_empty()
            || !index.timelines.is_empty()
            || !index.blocks.is_empty()
            || !index.observation_times.is_empty()
            || !index.chat_prefixes.is_empty()
        {
            writer.publish(&mut Index::default())?;
            writer.sweep(&Index::default())?;
        }
        return Ok(false);
    };
    let (descriptor, pages) = metadata_pages::review_header(root, file)?;
    if descriptor.watermark.sequence != manifest.value.watermark
        || descriptor.watermark.byte_offset != manifest.value.journal_byte_offset
    {
        return Err(invalid("clustered review frontier mismatch"));
    }
    let previous = storage::digest(&index)?;
    let previous_runs = index.operations.len() + index.contributions.len();
    let previous_operations = index.operations.len();
    let first_operation = index.operations.first().map(|run| run.file.clone());
    let mut pins = super::pins::Primaries::new();
    // Reconcile old generations against the same eligible set used for
    // new batches. An older merge may still include a recent partition.
    let (stable, _) = super::operation_partitions(&descriptor);
    let remaining = index.uncovered_operations(root, stable, &mut pins)?;
    let repairing_suffix = index.operations.len() + 1 == previous_operations
        && index
            .operations
            .first()
            .is_some_and(|run| Some(&run.file) == first_operation.as_ref());
    let current = descriptor.watermark.sequence.saturating_sub(1) / REVIEW_PARTITION_SIZE;
    let operations = stable
        .iter()
        .filter(|p| remaining.contains(p.file.as_str()))
        .map(|p| Input {
            file: p.file.clone(),
            sources: vec![p.file.clone()],
            rows: Some(u64::from(p.operation_count)),
            first: if p.bounds.unknown_start {
                i64::MIN
            } else {
                p.bounds.min_started_at_ms.unwrap_or(i64::MIN)
            },
            last: if p.bounds.unknown_end {
                i64::MAX
            } else {
                p.bounds.max_ended_at_ms.unwrap_or(i64::MAX)
            },
        })
        .collect();
    let mut tail = if let Some(tail) = index.paged_tail(root, &pages, &mut pins) {
        tail
    } else {
        index.prefix = None;
        let expanded;
        let fragments = if pages.is_empty() {
            &descriptor.contribution_fragments
        } else {
            expanded = metadata_pages::review_fragments(root, &pages)?;
            &expanded
        };
        index.uncovered_contributions(root, fragments, &mut pins)?
    };
    let last_rows = if let Some(prefix) = &index.prefix
        && prefix.pages.last() == pages.last()
    {
        prefix.last_rows
    } else if let Some(last) = pages.last() {
        metadata_pages::review_fragments(root, std::slice::from_ref(last))?.len()
    } else {
        0
    };
    // Only the writer can reclaim these runs. Keep canonical segment pins,
    // release all other pins before doing the expensive work.
    pin.release_projection();
    drop(pins);
    // A single replacement behind a valid leading run can still serve
    // that prefix. Stage its repair with the typed copies, as for an append.
    // Checkpoint independent runs during larger or unanchored rebuilds.
    let publication = if previous_runs != 0
        && index.operations.len() + index.contributions.len() + usize::from(repairing_suffix)
            == previous_runs
        && (pages.is_empty() || index.prefix.is_some())
        && tail.len() <= MAX_PARQUET_FILES
    {
        Publication::OnCompletion { staged: 0 }
    } else {
        Publication::EachRun
    };
    let mut builder = Builder {
        writer,
        index,
        started,
        connection: None,
        covered: HashSet::new(),
        publication,
    };
    if builder.build(Family::Operations, operations)?
        || builder.build(Family::Contributions, contributions(root, &tail))?
    {
        builder.checkpoint()?;
        return Ok(true);
    }
    #[cfg(test)]
    if let Some(observe) = super::tests::AFTER_PRIMARY.take() {
        observe()?;
    }
    if let Some(cutoff) = manifest.value.raw_admission_cutoff_at_ms
        && manifest.value.retired_observations != 0
        && manifest.value.retired_review_contributions == 0
        && !builder.index.contributions.is_empty()
        && builder.index.proof.as_ref().is_none_or(|proof| {
            !proof.covers(cutoff)
                || proof
                    .parts
                    .iter()
                    .any(|part| part.filter.pin(root).is_none())
        })
    {
        // Start a fresh bounded pass if the last sort used our scan budget.
        // The worker never needs both DuckDB sort buffers and all ID hashes.
        if started.elapsed() >= PASS && !builder.writer.full() {
            builder.checkpoint()?;
            return Ok(true);
        }
        drop(builder.connection.take());
        builder.index.proof = RecordProof::build(
            &mut builder.writer,
            &builder.index.contributions,
            started,
            Ids::Record.part_rows(),
        );
    }
    drop(builder.connection.take());
    let filters = builder.index.refresh_operation_proofs(
        &mut builder.writer,
        &descriptor.partitions,
        current,
        started,
        PASS,
    );
    let pending_measurements =
        builder
            .index
            .refresh_measurements(&mut builder.writer, started, PASS);
    // On failure sweep the unfinished copy before permitting another write.
    let pending_supplements = pending_measurements
        .and_then(|more| {
            if more {
                return Ok(true);
            }
            builder
                .index
                .refresh_timelines(&mut builder.writer, started, PASS)
        })
        .and_then(|more| {
            if more {
                return Ok(true);
            }
            builder
                .index
                .refresh_blocks(&mut builder.writer, started, PASS)
        });
    if pending_supplements.is_err()
        && matches!(
            builder.publication,
            Publication::OnCompletion { staged: 1.. }
        )
    {
        // The published generation still covers the old inputs. Discard
        // staged outputs only against that on-disk generation, never the
        // candidate whose optional copies could not be completed.
        if let Some(published) = storage::load(root) {
            builder.writer.sweep(&published)?;
        }
        return Ok(false);
    }
    tail.retain(|fragment| !builder.covered.contains(&fragment.file));
    if !pages.is_empty()
        && tail.len() <= MAX_PARQUET_FILES
        && (!builder.index.operations.is_empty() || !builder.index.contributions.is_empty())
    {
        builder.index.prefix = Some(Prefix {
            pages: pages.clone(),
            last_rows,
            tail,
        });
    }
    // Index recent observations only in spare time. A partial set or a
    // failed copy must neither defer publication nor request another pass.
    let mut observation_error = false;
    if matches!(pending_supplements, Ok(false)) && started.elapsed() < PASS {
        let deadline = (started + PASS).min(Instant::now() + Duration::from_secs(/*secs*/ 4));
        observation_error = builder
            .index
            .refresh_observation_times(&mut builder.writer, deadline)
            .is_err();
    }
    let changed = storage::digest(&builder.index)? != previous;
    if changed {
        builder.writer.publish(&mut builder.index)?;
    }
    // A failed optional copy must never prevent publication or leave its
    // partial output charged outside the shared budget.
    if changed || pending_supplements.is_err() || observation_error {
        builder.writer.sweep(&builder.index)?;
    }
    let more = [Family::Operations, Family::Contributions]
        .into_iter()
        .any(|family| merge_inputs(family.runs(&mut builder.index), family).is_some());
    if !more
        && !filters.pending
        && matches!(pending_supplements, Ok(false))
        && started.elapsed() < PASS
    {
        // The ordinary append is durable. Optional reductions must not
        // request another pass or postpone the global publisher indefinitely.
        let deadline = (started + PASS).min(Instant::now() + Duration::from_secs(/*secs*/ 4));
        if filters
            .coalesce(
                &mut builder.index,
                &mut builder.writer,
                &descriptor.partitions,
                current,
                deadline,
            )
            .is_err()
        {
            // A failed publish may leave the in-memory candidate ahead
            // of disk. A fresh pass must reload before any further sweep.
            tracing::debug!("optional operation proof merge deferred");
            return Ok(false);
        }
        if builder
            .index
            .refresh_chat_prefixes(
                &mut builder.writer,
                &manifest.value,
                &descriptor,
                &pages,
                deadline,
            )
            .is_err()
        {
            tracing::debug!("optional chat prefix refresh deferred");
        }
        // Only use spare time on an idle pass. Release the canonical
        // snapshot and writer before touching any optional read-ahead.
        drop(pin);
        drop(builder.writer);
        #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
        super::warm::prefetch(
            root,
            &builder.index,
            &manifest.value.thread_totals,
            &descriptor.partitions,
            started + PASS,
        );
        return Ok(false);
    }
    Ok(
        (more || filters.pending || pending_supplements.unwrap_or_default())
            && !builder.writer.full(),
    )
}

#[cfg(test)]
#[path = "review_accelerator_maintenance_tests.rs"]
mod tests;
