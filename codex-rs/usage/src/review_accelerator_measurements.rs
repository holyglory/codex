//! A narrow optional copy of the measurement prefix of each contribution
//! run. ID proofs, corrections and record counts still use the full facts.
use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;
use std::time::Instant;

use super::Index;
use super::Pin;
use super::Run;
use super::Selection;
use super::maintenance::rows;
use super::storage;
use super::storage::Writer;
use crate::Result;
use crate::duckdb_connection::ReadBudget;
use crate::review_state::invalid;
use crate::review_storage::parquet_source;
use crate::review_storage::query_error;
use crate::review_storage::quoted;

const COLUMNS: &str = "record_id, observed_at_ms, operation_id, response_id, thread_id, event,
    coverage, phase, activity, classification, input_tokens, cached_input_tokens, output_tokens,
    reasoning_output_tokens, provider_total_tokens, cache_write_input_tokens, missing_observations,
    observation_count, provider_total_unknowns, cache_write_unknowns, missing_observations_sum,
    work_native_project_id, workstream_id, work_outcome_id, metric_context, metric_price,
    actual_billing_micros, account_id, repository_id, worktree_key, model, has_measurement";

// Commit to the full input identity (including both stamps and its source
// digest) and the projection. A schema change can reuse the original runs.
fn key(source: &Run) -> Result<String> {
    storage::digest(&(COLUMNS, source))
}

fn pin(root: &Path, source: &str, run: &Run) -> Option<Pin> {
    let (pin, sources) = run.pin_sources(root)?;
    (sources == [source]).then_some(pin)
}

#[derive(Default)]
pub(super) struct Inputs {
    root: PathBuf,
    runs: BTreeMap<String, Run>,
    pins: OnceLock<Option<Vec<Pin>>>,
}

impl Inputs {
    pub(super) fn new(root: &Path, sources: &[Run], mut available: BTreeMap<String, Run>) -> Self {
        let mut inputs = Self::default();
        for source in sources {
            let Some(run) = key(source).ok().and_then(|key| available.remove(&key)) else {
                return Self::default();
            };
            if run.rows > source.rows || run.first != source.first || run.last != source.last {
                return Self::default();
            }
            inputs.runs.insert(source.file.clone(), run);
        }
        inputs.root = root.to_owned();
        inputs
    }
}

impl Selection {
    /// Only for a measurement-only scan. Keep fresh inputs in place and
    /// acquire all supplementary pins before exposing any filenames.
    pub(crate) fn measurement_files(&self, files: &[String]) -> Option<Vec<String>> {
        let inputs = &self.measurements;
        if inputs.runs.is_empty() || !files.iter().any(|file| storage::valid_name(file)) {
            return None;
        }
        inputs
            .pins
            .get_or_init(|| {
                inputs
                    .runs
                    .iter()
                    .map(|(source, run)| pin(&inputs.root, source, run))
                    .collect()
            })
            .as_ref()?;
        files
            .iter()
            .map(|file| {
                if storage::valid_name(file) {
                    Some(inputs.runs.get(file)?.file.clone())
                } else {
                    Some(file.clone())
                }
            })
            .collect()
    }
}

impl Index {
    /// Run after the primary outputs and proofs. A failed or interrupted copy
    /// leaves an ordinary marker for the next sweep and no published path.
    pub(super) fn refresh_measurements(
        &mut self,
        writer: &mut Writer<'_>,
        started: Instant,
        budget: Duration,
    ) -> Result<bool> {
        let mut old = std::mem::take(&mut self.measurements);
        let mut pending = Vec::new();
        for source in &self.contributions {
            let id = key(source)?;
            if let Some(run) = old.remove(&id)
                && run.rows <= source.rows
                && run.first == source.first
                && run.last == source.last
                && pin(writer.root, &source.file, &run).is_some()
            {
                self.measurements.insert(id, run);
            } else {
                pending.push((id, source));
            }
        }
        if pending.is_empty() || writer.full() {
            return Ok(false);
        }
        if started.elapsed() >= budget {
            return Ok(true);
        }
        let connection = crate::duckdb_connection::open_read_in_memory(ReadBudget::Report)
            .map_err(query_error)?;
        // The source is already ordered by has_measurement DESC, thread_id,
        // observed_at_ms. Preserve that order without sorting lifecycle rows.
        connection
            .execute_batch(
                "SET threads=1; SET memory_limit='512MiB'; SET preserve_insertion_order=true",
            )
            .map_err(query_error)?;
        for (id, source) in pending {
            if writer.full() {
                return Ok(false);
            }
            if started.elapsed() >= budget {
                return Ok(true);
            }
            let input = parquet_source(writer.root, std::slice::from_ref(&source.file))?;
            let count: u64 = connection
                .query_row(
                    &format!("SELECT count(*) FROM {input} WHERE has_measurement"),
                    [],
                    |row| row.get(0),
                )
                .map_err(query_error)?;
            if count > source.rows {
                return Err(invalid("invalid clustered measurement count"));
            }
            let run = writer.write_run(
                storage::Contents::Parquet,
                &mut [source.file.clone()],
                count,
                source.first,
                source.last,
                |path| {
                    let dest = quoted(&path.to_string_lossy());
                    connection
                        .execute_batch(&format!(
                            "COPY (SELECT {COLUMNS} FROM {input} WHERE has_measurement) \
                         TO {dest} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 8192)"
                        ))
                        .map_err(query_error)?;
                    if rows(path)? != count {
                        return Err(invalid("clustered measurement output count mismatch"));
                    }
                    Ok(())
                },
            )?;
            self.measurements.insert(id, run);
        }
        Ok(false)
    }
}
