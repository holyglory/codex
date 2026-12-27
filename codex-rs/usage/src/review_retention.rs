//! Incremental retirement of immutable review detail, prepared outside the
//! publication lock. Weighted summaries keep observation totals after detail
//! expires; operation counts already live in independent manifest summaries.
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use crate::ManifestStore;
use crate::Result;
use crate::StorageError;
use crate::UsageJournal;
use crate::UsageManifest;
use crate::projection_storage::ProjectionSlot;
use crate::reclamation::SnapshotPin;
use crate::review_index::IndexedInterval;
use crate::review_index::write_membership;
use crate::review_operation_storage::write_operation_rows;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_projection::load_review_projection;
use crate::review_projection::operation_bloom;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_state::ReviewOperation;
use crate::review_storage::CONTRIBUTION_COLUMNS;
use crate::review_storage::parquet_batches;
use crate::review_storage::parquet_source;
use crate::review_storage::query_error;
use crate::review_storage::query_rows_with_provenance;
use crate::review_storage::quoted;
use crate::review_storage::write_query;

const MAX_ROLLUP_INPUTS: usize = 8;

struct ReviewRetentionJob {
    _pin: SnapshotPin,
    root: PathBuf,
    source: std::sync::Arc<UsageManifest>,
    prepared: UsageManifest,
    projection: Option<ReviewProjectionDescriptor>,
    progress: bool,
}

impl ReviewRetentionJob {
    fn prepare(root: &Path, cutoff: i64, inactive_cutoff: i64) -> Result<Option<Self>> {
        let (mut pin, parsed) = SnapshotPin::load(root)?;
        let source = parsed.value;
        if UsageJournal::new(root.join("events.jsonl"))
            .checkpoint()?
            .sequence
            != source.watermark
        {
            return Ok(None);
        }
        let mut prepared = source.as_ref().clone();
        let stamp = format!(
            "{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );
        let (progress, projection) = retire(root, &mut prepared, cutoff, inactive_cutoff, &stamp)?;
        pin.release_projection();
        Ok(
            (prepared != *source || projection.is_some()).then_some(Self {
                _pin: pin,
                root: root.to_path_buf(),
                source,
                prepared,
                projection,
                progress,
            }),
        )
    }

    fn install(mut self) -> Result<bool> {
        let store = ManifestStore::new(self.root.join("manifest.json"));
        let Some(lock) = store.lock_if_current(&self.source)? else {
            return Ok(false);
        };
        // The snapshot lock now protects both the source and unpublished
        // sidecars. Do not let our own pin block reclaim, or write a full
        // descriptor for a job whose source was already superseded.
        drop(self._pin);
        if let Some(projection) = self.projection {
            let slot = ProjectionSlot::reserve(&self.root, &self.source)?;
            self.prepared.review_projection_file = Some(slot.write(&self.root, projection)?);
            #[cfg(unix)]
            std::fs::File::open(self.root.join("segments"))?.sync_all()?;
        }
        let coverage = crate::review_projection::work_assignment_coverage_sequence(
            &self.root,
            &self.prepared,
        )?;
        if !store.save_if_drained(&mut self.prepared)? {
            return Ok(false);
        }
        let root = self.root.clone();
        let progress = self.progress;
        drop(lock);
        let pruned = coverage
            .and_then(|sequence| crate::work_binding_store::prune_before(&root, sequence).ok())
            .unwrap_or(false);
        Ok(progress || pruned)
    }
}

pub(crate) fn maintain(root: &Path, cutoff: i64, inactive_cutoff: i64) -> Result<bool> {
    match ReviewRetentionJob::prepare(root, cutoff, inactive_cutoff)? {
        Some(job) => job.install(),
        None => Ok(false),
    }
}

/// Prepare one operation partition, contribution fragment and classification
/// sidecar, plus at most eight summary inputs. A snapshot pin must protect
/// these immutable inputs and unpublished outputs until manifest installation.
fn retire(
    root: &Path,
    manifest: &mut UsageManifest,
    cutoff_at_ms: i64,
    inactive_cutoff_at_ms: i64,
    stamp: &str,
) -> Result<(bool, Option<ReviewProjectionDescriptor>)> {
    let cutoff = manifest
        .review_retention_cutoff_at_ms
        .map_or(cutoff_at_ms, |previous| previous.max(cutoff_at_ms));
    let Some(mut descriptor) = load_review_projection(root, manifest)? else {
        manifest.review_retention_cutoff_at_ms = Some(cutoff);
        return Ok((false, None));
    };
    let original = descriptor.clone();
    if descriptor.work_assignment_coverage_sequence.is_none()
        && descriptor.work_assignment_pending_partitions.is_empty()
    {
        descriptor.work_assignment_pending_partitions.extend(
            descriptor
                .partitions
                .iter()
                .map(|partition| partition.partition),
        );
    }
    if descriptor.retention_scan_remaining == 0 {
        descriptor.retention_scan_offset = 0;
        descriptor.retention_scan_remaining = descriptor
            .partitions
            .len()
            .max(descriptor.contribution_fragments.len())
            .max(descriptor.classification_files.len());
    }
    let index = descriptor.retention_scan_offset;
    if descriptor.retention_scan_remaining != 0 {
        descriptor.retention_scan_offset = index.saturating_add(1);
        descriptor.retention_scan_remaining -= 1;
    }
    let connection = crate::duckdb_connection::open_maintenance().map_err(query_error)?;
    let inactive_threads = manifest
        .thread_last_activity_at_ms
        .iter()
        .filter(|(_, at)| **at < inactive_cutoff_at_ms)
        .map(|(thread, _)| thread.as_str())
        .collect::<BTreeSet<_>>();
    let inactive = if inactive_threads.is_empty() {
        "false".to_string()
    } else {
        format!(
            "COALESCE(thread_id IN ({}), false)",
            inactive_threads
                .iter()
                .map(|id| quoted(id))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let mut retired_operations = 0_u64;
    let mut retired_operation_ids = BTreeSet::new();
    let mut assignment_ready = true;
    let mut assignment_changed = false;
    if let Some(partition) = descriptor.partitions.get(index).cloned() {
        let source = parquet_source(root, std::slice::from_ref(&partition.file))?;
        let mut rows = query_rows_with_provenance::<ReviewOperation>(
            &connection,
            &format!("SELECT * FROM {source}"),
            REVIEW_PARTITION_SIZE as usize,
        )?;
        if descriptor
            .work_assignment_pending_partitions
            .contains(&partition.partition)
        {
            let before = rows.clone();
            match crate::assign_work_dimensions(root, &mut rows, &[]) {
                crate::WorkAssignmentCoverage::Complete => {
                    descriptor
                        .work_assignment_pending_partitions
                        .remove(&partition.partition);
                    assignment_changed = rows != before;
                }
                crate::WorkAssignmentCoverage::Unavailable => {
                    assignment_ready = false;
                }
            }
            if descriptor.work_assignment_pending_partitions.is_empty() {
                descriptor.work_assignment_coverage_sequence = Some(
                    descriptor
                        .work_assignment_coverage_sequence
                        .unwrap_or_default()
                        .max(descriptor.watermark.sequence),
                );
            }
        }
        if assignment_ready {
            let assignment_partition = partition.partition;
            let expired = |row: &ReviewOperation| {
                row.terminal_observed
                    && (row
                        .ended_at_ms
                        .or(row.started_at_ms)
                        .unwrap_or(row.observed_at_ms)
                        < cutoff
                        || row
                            .thread_id
                            .as_deref()
                            .is_some_and(|id| inactive_threads.contains(id)))
            };
            let candidates = rows
                .iter()
                .filter(|row| expired(row))
                .cloned()
                .collect::<Vec<_>>();
            let referenced = crate::review_aggregate::referenced_operations(
                root,
                &connection,
                &descriptor,
                &candidates,
            )?;
            let mut retired = Vec::new();
            rows.retain(|row| {
                let retire = expired(row) && !referenced.contains(&row.operation_id);
                if retire {
                    retired_operation_ids.insert(row.operation_id.clone());
                    retired.push(row.clone());
                }
                !retire
            });
            retired_operations = retired_operation_ids.len() as u64;
            if retired_operations != 0 {
                crate::review_aggregate::retain_operations(
                    root,
                    &connection,
                    &mut descriptor,
                    &retired,
                    &inactive,
                    stamp,
                )?;
            }
            if retired_operations != 0 || assignment_changed {
                if rows.is_empty() {
                    descriptor.partitions.remove(index);
                    for partitions in descriptor.dimension_partitions.values_mut() {
                        partitions.retain(|value| *value != assignment_partition);
                    }
                } else {
                    let mut retained = partition;
                    retained.file = format!("review-operation-retained-{stamp}.parquet");
                    retained.operation_index_file =
                        format!("review-operation-index-retained-{stamp}.parquet");
                    retained.membership_file =
                        format!("review-membership-retained-{stamp}.parquet");
                    write_operation_rows(root, &retained.file, &rows)?;
                    let source = parquet_source(root, std::slice::from_ref(&retained.file))?;
                    write_query(
                        &connection,
                        root,
                        &retained.operation_index_file,
                        &format!(
                            "SELECT operation_id, first_sequence FROM {source} ORDER BY operation_id"
                        ),
                    )?;
                    retained.bounds = write_membership(
                        root,
                        &retained.membership_file,
                        &retained.file,
                        rows.iter().map(|row| IndexedInterval {
                            account_id: row.account_id.as_deref(),
                            thread_id: row.thread_id.as_deref(),
                            repository_id: row.repository_id.as_deref(),
                            model: row.model.as_deref(),
                            start: row.started_at_ms,
                            end: row.ended_at_ms,
                        }),
                    )?;
                    retained.operation_count = rows.len() as u32;
                    retained.open_operations =
                        rows.iter().filter(|row| !row.terminal_observed).count() as u32;
                    if descriptor.operation_id_index_file.is_none() {
                        retained.operation_id_bloom = operation_bloom(&rows);
                    }
                    retained.operation_sequences =
                        Some(crate::operation_id_index::live_sequences(&rows));
                    descriptor.partitions[index] = retained;
                }
                // Per-partition memberships now name the rewritten file. The old
                // cumulative index cannot safely route queries to it.
                descriptor.membership_index_file = None;
            }
        }
    }
    let mut retired_contributions = 0_u64;
    if assignment_ready
        && let Some(fragment) = descriptor.contribution_fragments.get(index).cloned()
    {
        let previous_file = fragment.file.clone();
        let source = format!(
            "({})",
            crate::reader_query::parquet_source(
                &root.join("segments"),
                std::slice::from_ref(&fragment.file),
                &crate::report_query::sql_columns(CONTRIBUTION_COLUMNS),
            )?
        );
        // Raw detail must disappear first: until then a newly published token
        // correction can still target its identity. The corresponding review
        // row must remain available to consume that same signed correction.
        let mapping_complete = manifest
            .segment_files
            .iter()
            .all(|file| manifest.review_segment_contributions.contains_key(file));
        let mapped = mapping_complete.then(|| {
            manifest
                .segment_files
                .iter()
                .filter(|file| {
                    manifest.review_segment_contributions[*file].contains(&fragment.file)
                })
                .cloned()
                .collect::<Vec<_>>()
        });
        let raw_files = mapped.as_ref().unwrap_or(&manifest.segment_files);
        let mut predicate = format!("(observed_at_ms < {cutoff} OR {inactive})");
        if !raw_files.is_empty() {
            // Legacy mappings may require every raw file. Subtract live IDs
            // from just this fragment, including matches in later batches.
            connection
                .execute_batch(&format!(
                    "CREATE TEMP TABLE retirement_candidates AS \
                 SELECT DISTINCT record_id FROM {source} WHERE {predicate}"
                ))
                .map_err(query_error)?;
            for batch in parquet_batches(root, raw_files, crate::read_cancel::check)? {
                crate::duckdb_connection::reset_external_file_cache(&connection)?;
                if !connection
                    .query_row(
                        "SELECT EXISTS (SELECT 1 FROM retirement_candidates)",
                        [],
                        |row| row.get::<_, bool>(0),
                    )
                    .map_err(query_error)?
                {
                    break;
                }
                let raw = parquet_source(root, batch)?;
                connection.execute_batch(&format!(
                    "DELETE FROM retirement_candidates WHERE record_id IN (SELECT id FROM {raw})"
                )).map_err(query_error)?;
            }
            predicate.push_str(" AND record_id IN (SELECT record_id FROM retirement_candidates)");
        }
        retired_contributions = connection
            .query_row(
                &format!("SELECT count(*) FROM {source} WHERE {predicate}"),
                [],
                |row| row.get(0),
            )
            .map_err(query_error)?;
        if retired_contributions != 0 {
            let file = format!("review-contribution-rollup-{stamp}.parquet");
            let bucket = format!("CASE WHEN {inactive} THEN NULL ELSE {} END", hour_bucket());
            let retiring = crate::review_aggregate::retained_contribution_source(
                root,
                &connection,
                manifest,
                &descriptor,
                &format!("(SELECT * FROM {source} WHERE {predicate})"),
            )?;
            write_query(
                &connection,
                root,
                &file,
                &contribution_rollup_query(&format!("({retiring})"), stamp, "detail", &bucket),
            )?;
            descriptor.contribution_rollup_files.push(file);
            let (first, last): (Option<i64>, Option<i64>) = connection.query_row(
                &format!("SELECT min(observed_at_ms), max(observed_at_ms) FROM {source} WHERE NOT ({predicate})"),
                [], |row| Ok((row.get(0)?, row.get(1)?)),
            ).map_err(query_error)?;
            let mut replacement_file = None;
            if let (Some(first), Some(last)) = (first, last) {
                let mut retained = fragment;
                retained.file = format!("review-contribution-retained-{stamp}.parquet");
                retained.membership_file =
                    format!("review-contribution-membership-retained-{stamp}.parquet");
                write_query(
                    &connection,
                    root,
                    &retained.file,
                    &format!("SELECT * FROM {source} WHERE NOT ({predicate})"),
                )?;
                let retained_source = parquet_source(root, std::slice::from_ref(&retained.file))?;
                let dimensions = [
                    ("all", "''"),
                    ("account", "account_id"),
                    ("thread", "thread_id"),
                    ("repository", "repository_id"),
                    ("model", "model"),
                ]
                .into_iter()
                .map(|(kind, id)| {
                    format!(
                        "SELECT '{kind}' AS dimension_kind, {id} AS dimension_id, observed_at_ms \
                            FROM {retained_source} WHERE {id} IS NOT NULL"
                    )
                })
                .collect::<Vec<_>>()
                .join(" UNION ALL ");
                write_query(
                    &connection,
                    root,
                    &retained.membership_file,
                    &format!(
                        "SELECT dimension_kind, dimension_id, {} AS segment_file, \
                     min(observed_at_ms) AS min_started_at_ms, max(observed_at_ms) AS max_ended_at_ms, \
                     false AS unknown_start, false AS unknown_end FROM ({dimensions}) GROUP BY ALL",
                        quoted(&retained.file),
                    ),
                )?;
                retained.min_observed_at_ms = first;
                retained.max_observed_at_ms = last;
                replacement_file = Some(retained.file.clone());
                descriptor.contribution_fragments[index] = retained;
            } else {
                descriptor.contribution_fragments.remove(index);
            }
            for files in manifest.review_segment_contributions.values_mut() {
                files.retain_mut(|file| {
                    if *file != previous_file {
                        return true;
                    }
                    match &replacement_file {
                        Some(replacement) => {
                            file.clone_from(replacement);
                            true
                        }
                        None => false,
                    }
                });
            }
        }
    }
    let mut retired_classifications = 0_u64;
    if assignment_ready && let Some(file) = descriptor.classification_files.get(index).cloned() {
        let source = parquet_source(root, std::slice::from_ref(&file))?;
        let addresses =
            crate::review_aggregate::operation_addresses(root, &connection, &descriptor, &source)?;
        let live = if addresses.is_empty() {
            "false".to_string()
        } else {
            let ids = addresses
                .keys()
                .map(|id| quoted(id))
                .collect::<Vec<_>>()
                .join(", ");
            format!("c.operation_id IN ({ids})")
        };
        let retired_ids = if retired_operation_ids.is_empty() {
            "false".to_string()
        } else {
            format!(
                "c.operation_id IN ({})",
                retired_operation_ids
                    .iter()
                    .map(|id| quoted(id))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        let predicate = format!("NOT ({live}) AND (c.observed_at_ms < {cutoff} OR {retired_ids})");
        let (total, retired): (u64, u64) = connection
            .query_row(
                &format!("SELECT count(*), count(*) FILTER (WHERE {predicate}) FROM {source} c"),
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(query_error)?;
        retired_classifications = retired;
        if retired_classifications != 0 {
            if retired == total {
                descriptor.classification_files.remove(index);
            } else {
                let file = format!("review-classification-retained-{stamp}.parquet");
                write_query(
                    &connection,
                    root,
                    &file,
                    &format!("SELECT c.* FROM {source} c WHERE NOT ({predicate})"),
                )?;
                descriptor.classification_files[index] = file;
            }
        }
    }
    let inputs = descriptor
        .contribution_rollup_files
        .iter()
        .take(MAX_ROLLUP_INPUTS)
        .cloned()
        .collect::<Vec<_>>();
    let mut merged = false;
    if assignment_ready && !inputs.is_empty() {
        let source = format!(
            "({})",
            crate::reader_query::parquet_source(
                &root.join("segments"),
                &inputs,
                &crate::report_query::sql_columns(CONTRIBUTION_COLUMNS),
            )?
        );
        let needs_conversion = inputs.len() > 1 || connection.query_row(&format!(
            "SELECT EXISTS (SELECT 1 FROM {source} WHERE {inactive} AND NOT starts_with(record_id, 'review-lifetime:'))"
        ), [], |row| row.get::<_, bool>(0)).map_err(query_error)?;
        if needs_conversion {
            let bucket = format!(
                "CASE WHEN {inactive} OR starts_with(record_id, 'review-lifetime:') THEN NULL ELSE {} END",
                hour_bucket()
            );
            let file = format!("review-contribution-merged-{stamp}.parquet");
            write_query(
                &connection,
                root,
                &file,
                &contribution_rollup_query(&source, stamp, "merged", &bucket),
            )?;
            descriptor.contribution_rollup_files.drain(..inputs.len());
            descriptor.contribution_rollup_files.push(file);
            merged = true;
        }
    }
    if assignment_ready {
        merged |= crate::review_aggregate::merge_operation_rollups(
            root,
            &connection,
            &mut descriptor,
            &inactive,
            stamp,
        )?;
    }
    descriptor.review_retention_cutoff_at_ms = Some(cutoff);
    descriptor.retired_operation_rows = descriptor
        .retired_operation_rows
        .checked_add(retired_operations)
        .ok_or_else(|| StorageError::InvalidData("retired review rows overflow".into()))?;
    descriptor.retired_contribution_rows = descriptor
        .retired_contribution_rows
        .checked_add(retired_contributions)
        .ok_or_else(|| StorageError::InvalidData("retired contribution rows overflow".into()))?;
    manifest.review_retention_cutoff_at_ms = Some(cutoff);
    manifest.retired_review_operations = manifest
        .retired_review_operations
        .checked_add(retired_operations)
        .ok_or_else(|| StorageError::InvalidData("retired operation count overflow".into()))?;
    manifest.retired_review_contributions = manifest
        .retired_review_contributions
        .checked_add(retired_contributions)
        .ok_or_else(|| StorageError::InvalidData("retired contribution count overflow".into()))?;
    manifest.retired_review_classifications = manifest
        .retired_review_classifications
        .checked_add(retired_classifications)
        .ok_or_else(|| StorageError::InvalidData("retired classification count overflow".into()))?;
    let progress = retired_operations != 0
        || retired_contributions != 0
        || retired_classifications != 0
        || merged;
    if progress {
        manifest
            .snapshot_generation
            .checked_add(1)
            .ok_or_else(|| StorageError::InvalidData("snapshot generation exhausted".into()))?;
        manifest.mark_snapshot(manifest.watermark, manifest.freshness);
    }
    Ok((progress, (descriptor != original).then_some(descriptor)))
}

fn hour_bucket() -> &'static str {
    "observed_at_ms::HUGEINT - ((observed_at_ms::HUGEINT % 3600000 + 3600000) % 3600000)"
}

/// A generated lifetime id marks the absence of an hourly bucket, so resuming
/// a chat never recreates discarded detail. The observation time remains the
/// first represented observation; finite reports declare partial retention.
fn contribution_rollup_query(source: &str, stamp: &str, suffix: &str, bucket: &str) -> String {
    let normalized = crate::cost_rollup::rollup(source);
    let source = format!("({normalized})");
    let cost = crate::cost_rollup::aggregated_json();
    let cost_dimensions = crate::cost_rollup::IDENTITY
        .iter()
        .map(|field| format!("provenance.{field}"))
        .collect::<Vec<_>>()
        .join(", ");
    let dimensions = [
        "account_id",
        "thread_id",
        "repository_id",
        "worktree_key",
        "model",
        "tool",
        "event",
        "coverage",
        "phase",
        "activity",
        "classification",
        "work_native_project_id",
        "workstream_id",
        "work_outcome_id",
    ]
    .join(", ");
    let grouped = format!(
        "SELECT {bucket} AS bucket_at_ms, {dimensions}, \
         min(source_sequence) AS source_sequence, min(observed_at_ms) AS observed_at_ms, \
         sum(input_tokens::HUGEINT)::BIGINT AS input_tokens, \
         sum(cached_input_tokens::HUGEINT)::BIGINT AS cached_input_tokens, \
         sum(output_tokens::HUGEINT)::BIGINT AS output_tokens, \
         sum(reasoning_output_tokens::HUGEINT)::BIGINT AS reasoning_output_tokens, \
         CASE WHEN count(*) FILTER (WHERE provider_total_tokens IS NOT NULL) = 0 THEN NULL ELSE \
              sum(provider_total_tokens::HUGEINT)::UBIGINT END AS provider_total_tokens, \
         CASE WHEN count(*) FILTER (WHERE cache_write_input_tokens IS NOT NULL) = 0 THEN NULL ELSE \
              sum(cache_write_input_tokens::HUGEINT)::UBIGINT END AS cache_write_input_tokens, \
         sum(COALESCE(observation_count, 1))::UBIGINT AS observation_count, \
         sum(CASE WHEN provider_total_unknowns IS NOT NULL THEN provider_total_unknowns \
                  WHEN provider_total_tokens IS NULL THEN 1 ELSE 0 END)::UBIGINT AS provider_total_unknowns, \
         sum(CASE WHEN cache_write_unknowns IS NOT NULL THEN cache_write_unknowns \
                  WHEN cache_write_input_tokens IS NULL THEN 1 ELSE 0 END)::UBIGINT AS cache_write_unknowns, \
         NULLIF(sum(COALESCE(missing_observations_sum, missing_observations, 0)), 0)::UBIGINT AS missing_observations_sum \
         ,any_value(context_size) AS context_size, {cost} AS cost_provenance, \
         CASE WHEN count(*) FILTER (WHERE actual_billing_micros IS NULL) = count(*) THEN NULL \
              ELSE sum(actual_billing_micros::HUGEINT)::UBIGINT END AS actual_billing_micros \
         FROM {source} GROUP BY bucket_at_ms, {dimensions}, {cost_dimensions}"
    );
    format!(
        "SELECT concat(CASE WHEN bucket_at_ms IS NULL THEN 'review-lifetime:' ELSE 'review-rollup:' END, \
         '{stamp}:{suffix}:', row_number() OVER ()) AS record_id, source_sequence, \
         observed_at_ms, NULL::VARCHAR AS operation_id, NULL::VARCHAR AS response_id, \
         account_id, thread_id, repository_id, worktree_key, model, tool, event, coverage, phase, activity, \
         classification, input_tokens, cached_input_tokens, output_tokens, reasoning_output_tokens, \
         provider_total_tokens, cache_write_input_tokens, NULL::UBIGINT AS missing_observations, \
         observation_count, provider_total_unknowns, cache_write_unknowns, missing_observations_sum, \
         NULL::UBIGINT AS attempt_number, NULL::VARCHAR AS rework_of_operation_id, \
         work_native_project_id, workstream_id, work_outcome_id, context_size, cost_provenance, actual_billing_micros \
         FROM ({grouped})"
    )
}

#[cfg(test)]
#[path = "review_retention_tests.rs"]
mod tests;
