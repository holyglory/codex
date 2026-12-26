//! Compact immutable operation timelines. Detail rows retain all response
//! and retry links. Other operations share dimensions, with a parallel ID
//! list that timing-only scans can skip. Journal and classification overlays
//! are always applied at read time.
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
use super::storage;
use super::storage::Writer;
use crate::Result;
use crate::duckdb_connection::ReadBudget;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_state::invalid;
use crate::review_storage::parquet_source;
use crate::review_storage::query_error;
use crate::review_storage::quoted;

const DIMENSIONS: &str =
    "thread_id, agent_id, kind, repository_id, worktree_key, account_id, model,
    phase, activity, classification, tool, outcome, work_native_project_id, workstream_id,
    work_outcome_id";
const GROUPABLE: &str = "response_id IS NULL AND kind IS DISTINCT FROM 'model_request'
    AND retry_of_operation_id IS NULL AND rework_of_operation_id IS NULL";

fn projection(source: &str) -> String {
    // Both lists consume the same rows, in the same single-threaded order.
    // The address partition caps a list even for a single very active chat.
    // The detail branch keeps the source's thread/time order. Sorting only
    // groups avoids a wide sort over the individual operations.
    format!(
        "SELECT {DIMENSIONS}, first_sequence, started_at_ms, ended_at_ms, terminal_observed,
                attempt_number, operation_id, response_id, retry_of_operation_id, rework_of_operation_id
         FROM {source} WHERE NOT ({GROUPABLE})
         UNION ALL BY NAME
         (SELECT {DIMENSIONS},
                list(struct_pack(first_sequence := first_sequence, started_at_ms := started_at_ms,
                     ended_at_ms := ended_at_ms, terminal_observed := terminal_observed,
                     attempt_number := attempt_number)) AS intervals,
                list(operation_id) AS operation_ids
          FROM {source} WHERE {GROUPABLE}
          GROUP BY {DIMENSIONS}, ((first_sequence - 1::UBIGINT) // {REVIEW_PARTITION_SIZE}::UBIGINT)
          ORDER BY thread_id)"
    )
}

// Timelines count the original operations, including every list element.
// The key also binds both stamps, the canonical source digest and the SQL.
fn key(source: &Run) -> Result<String> {
    storage::digest(&(projection("operations"), source))
}

fn matches(source: &Run, run: &Run) -> bool {
    source.rows == run.rows && source.first == run.first && source.last == run.last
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
            let Some(run) = key(source).ok().and_then(|id| available.remove(&id)) else {
                return Self::default();
            };
            if !matches(source, &run) {
                return Self::default();
            }
            inputs.runs.insert(source.file.clone(), run);
        }
        inputs.root = root.to_owned();
        inputs
    }
}

impl Selection {
    /// Map only the clustered operation prefix. Fresh partitions, detail
    /// pages and the journal must continue to use their original sources.
    pub(crate) fn timeline_files(&self, files: &[String]) -> Option<Vec<String>> {
        let inputs = &self.timelines;
        if files.is_empty() || inputs.runs.is_empty() {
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
            .map(|file| Some(inputs.runs.get(file)?.file.clone()))
            .collect()
    }
}

impl Index {
    pub(super) fn refresh_timelines(
        &mut self,
        writer: &mut Writer<'_>,
        started: Instant,
        budget: Duration,
    ) -> Result<bool> {
        let mut old = std::mem::take(&mut self.timelines);
        let mut pending = Vec::new();
        for source in &self.operations {
            let id = key(source)?;
            if let Some(run) = old.remove(&id)
                && matches(source, &run)
                && pin(writer.root, &source.file, &run).is_some()
            {
                self.timelines.insert(id, run);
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
        let db = crate::duckdb_connection::open_read_in_memory(ReadBudget::Report)
            .map_err(query_error)?;
        db.execute_batch(
            "SET threads=1; SET memory_limit='1GiB'; SET preserve_insertion_order=true;
             SET enable_external_file_cache=false",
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
            let sql = projection(&input);
            let run = writer.write_run(
                storage::Contents::Parquet,
                &mut [source.file.clone()],
                source.rows,
                source.first,
                source.last,
                |path| {
                    let dest = quoted(&path.to_string_lossy());
                    db.execute_batch(&format!(
                        "COPY ({sql}) TO {dest} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048)"
                    )).map_err(query_error)?;
                    // A missing list is a single detail row. Never accept
                    // empty lists or a projection with unpaired addresses.
                    let counts: (u64, u64) = db.query_row(
                        &format!(
                            "SELECT coalesce(sum(coalesce(len(intervals),1)),0)::UBIGINT,
                                    count(*) FILTER (WHERE len(intervals) IS DISTINCT FROM len(operation_ids)
                                        OR len(intervals) NOT BETWEEN 1 AND {REVIEW_PARTITION_SIZE}
                                        OR (intervals IS NULL) <> (first_sequence IS NOT NULL))
                             FROM read_parquet({dest})"
                        ),
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    ).map_err(query_error)?;
                    if counts != (source.rows, 0) {
                        return Err(invalid("clustered timeline coverage mismatch"));
                    }
                    Ok(())
                },
            )?;
            self.timelines.insert(id, run);
        }
        Ok(false)
    }
}
