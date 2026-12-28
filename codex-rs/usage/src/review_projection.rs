//! Immutable operation-state partitions and append-only observation projections.
//! A manifest replacement publishes all files together; old readers keep their
//! exact descriptor and files even when an open operation subsequently finishes.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;

use duckdb::Connection;
use serde::Deserialize;
use serde::Serialize;

use crate::JournalCheckpoint;
use crate::Result;
use crate::StorageError;
use crate::UsageManifest;
use crate::UsageRecord;
use crate::id_index::id_hash;
use crate::operation_id_index;
use crate::operation_id_index::OperationIdEntry;
use crate::operation_id_index::OperationIdIndex;
use crate::projection_storage::ProjectionSlot;
use crate::review_counts::ReviewCounts;
use crate::review_counts::ReviewCountsUpdate;
use crate::review_counts::read_review_counts_map;
use crate::review_index::IndexedInterval;
use crate::review_index::ReviewIntervalBounds;
use crate::review_index::write_membership;
use crate::review_operation_storage::write_operation_rows;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_state::ReviewClassification;
use crate::review_state::ReviewContribution;
use crate::review_state::ReviewOperation;
use crate::review_state::invalid;
use crate::review_state::lifecycle;
use crate::review_storage::CLASSIFICATION_COLUMNS;
use crate::review_storage::CONTRIBUTION_COLUMNS;
use crate::review_storage::OPERATION_INDEX_COLUMNS;
use crate::review_storage::parquet_batches;
use crate::review_storage::parquet_source;
use crate::review_storage::query_rows;
use crate::review_storage::query_rows_with_provenance;
use crate::review_storage::quoted;
use crate::review_storage::segment_path;
use crate::review_storage::write_rows;

/// One current bounded operation partition; replaced files remain pinned by
/// previous descriptors. Bounds cover every row, including unknown endpoints.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewPartition {
    pub partition: u64,
    pub file: String,
    /// Sorted id/first-sequence lookup; contains no operation observation data.
    pub operation_index_file: String,
    pub membership_file: String,
    pub operation_count: u32,
    pub open_operations: u32,
    pub bounds: ReviewIntervalBounds,
    /// Optional pruning hint for the Parquet address lookup. Indexed
    /// projections leave it empty. An empty filter never excludes a file.
    #[serde(default)]
    pub operation_id_bloom: Vec<u64>,
    /// Exact live first-sequence membership after any row retires. None means
    /// no operation address has retired from this partition since its creation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_sequences: Option<Vec<u64>>,
}

/// Canonical record contributions in one immutable bounded publication batch.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewContributionFragment {
    pub file: String,
    pub membership_file: String,
    pub min_observed_at_ms: i64,
    pub max_observed_at_ms: i64,
}

/// Pinned review schema and exact consumed journal frontier. A value other than
/// one for complete_from_sequence explicitly identifies unobserved older facts.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReviewProjectionDescriptor {
    pub version: u32,
    pub watermark: JournalCheckpoint,
    pub complete_from_sequence: u64,
    /// Operation-owned global exact runs; absent legacy pointers use Parquet.
    #[serde(default)]
    pub operation_id_index_file: Option<String>,
    pub partitions: Vec<ReviewPartition>,
    pub contribution_fragments: Vec<ReviewContributionFragment>,
    /// Compact dimension summaries, independent of operation data files.
    #[serde(default)]
    pub counts_file: Option<String>,
    /// Never filter taxonomy sidecars by correction observation time.
    pub classification_files: Vec<String>,
    /// Compact dimension-to-partition routing for finite repository/account
    /// review selection; missing entries fall back to membership files.
    #[serde(default)]
    pub dimension_partitions: BTreeMap<String, Vec<u64>>,
    /// One compact membership index for foreground finite-window selection.
    #[serde(default)]
    pub membership_index_file: Option<String>,
    /// Weighted operation summaries replacing operation detail after its
    /// retention horizon. Detail partitions remain the only source for
    /// operation pages; reports may merge these rows for finite aggregates.
    #[serde(default)]
    pub operation_rollup_files: Vec<String>,
    /// Weighted contribution summaries replacing immutable observation
    /// fragments after their retention horizon.
    #[serde(default)]
    pub contribution_rollup_files: Vec<String>,
    /// Monotonic review-detail retirement cutoff, in observation milliseconds.
    #[serde(default)]
    pub review_retention_cutoff_at_ms: Option<i64>,
    /// Number of canonical operation and contribution rows represented by
    /// retained rollups. These are coverage metadata, never all-time counts.
    #[serde(default)]
    pub retired_operation_rows: u64,
    #[serde(default)]
    pub retired_contribution_rows: u64,
    /// Bounded partition cursor for background retirement work.
    #[serde(default)]
    pub retention_scan_offset: usize,
    /// Remaining positions in the frozen scan cycle. New publication batches
    /// cannot extend a cycle and keep older detail from being revisited.
    #[serde(default)]
    pub retention_scan_remaining: usize,
    /// Assignment validation proof installed with this exact projection.
    /// Ordinary publication may advance while unavailable scopes withhold it.
    #[serde(default)]
    pub work_assignment_coverage_sequence: Option<u64>,
    /// Metadata-only queue for bounded validation/repair after legacy reads or
    /// an unavailable binding dependency. It never blocks ordinary capture.
    #[serde(default)]
    pub work_assignment_pending_partitions: BTreeSet<u64>,
}

const BLOOM_BITS_PER_OPERATION: usize = 8;
const BLOOM_HASHES: usize = 4;

/// Read only proof installed with the manifest's exact projection. A pending
/// repair can retain an older valid frontier; missing/invalid proof never
/// authorizes binding-history reclamation.
pub(crate) fn work_assignment_coverage_sequence(
    root: &Path,
    manifest: &UsageManifest,
) -> Result<Option<u64>> {
    Ok(
        load_review_projection_shared(root, manifest)?.and_then(|descriptor| {
            descriptor
                .work_assignment_coverage_sequence
                .filter(|sequence| {
                    *sequence <= descriptor.watermark.sequence && *sequence <= manifest.watermark
                })
        }),
    )
}

pub(crate) fn operation_bloom(rows: &[ReviewOperation]) -> Vec<u64> {
    let bits = (rows.len().max(1) * BLOOM_BITS_PER_OPERATION).next_power_of_two();
    let mut bloom = vec![0; bits.div_ceil(64)];
    for row in rows {
        bloom_insert(&mut bloom, &row.operation_id);
    }
    bloom
}

fn bloom_insert(bloom: &mut [u64], id: &str) {
    let bits = bloom.len() * 64;
    let hash = id_hash(id);
    for index in bloom_hashes(hash, bits) {
        bloom[index / 64] |= 1u64 << (index % 64);
    }
}

fn bloom_maybe_contains(bloom: &[u64], hash: u64) -> bool {
    if bloom.is_empty() {
        return true;
    }
    let bits = bloom.len() * 64;
    bloom_hashes(hash, bits)
        .into_iter()
        .all(|index| bloom[index / 64] & (1u64 << (index % 64)) != 0)
}

fn bloom_hashes(hash: u64, bits: usize) -> [usize; BLOOM_HASHES] {
    [
        hash,
        hash.rotate_left(17) ^ 0x9e3779b97f4a7c15,
        hash.rotate_left(31) ^ 0xc2b2ae3d27d4eb4f,
        hash.rotate_left(47) ^ 0x165667b19e3779f9,
    ]
    .map(|value| value as usize % bits)
}

/// Open only the immutable descriptor referenced by this manifest generation.
/// None means no operation coverage was published, never a history fallback.
pub fn load_review_projection(
    root: &Path,
    manifest: &UsageManifest,
) -> Result<Option<ReviewProjectionDescriptor>> {
    Ok(load_review_projection_shared(root, manifest)?.map(std::sync::Arc::unwrap_or_clone))
}

pub(crate) fn load_review_projection_shared(
    root: &Path,
    manifest: &UsageManifest,
) -> Result<Option<std::sync::Arc<ReviewProjectionDescriptor>>> {
    let descriptor = manifest
        .review_projection_file
        .as_deref()
        .map(|file| load_descriptor(root, file))
        .transpose()?;
    if descriptor.as_ref().is_some_and(|descriptor| {
        descriptor.watermark.sequence != manifest.watermark
            || descriptor.watermark.byte_offset != manifest.journal_byte_offset
    }) {
        return Err(invalid("review projection and manifest frontiers disagree"));
    }
    Ok(descriptor)
}

pub(crate) struct PublishedProjection {
    pub file: String,
    pub counts: BTreeMap<String, ReviewCounts>,
    // A batch appends at most one fragment. Returning it directly avoids
    // decoding two complete historical indexes to rediscover its name.
    pub contribution: Option<String>,
}

pub(crate) fn publish_review_projection(
    root: &Path,
    manifest: &UsageManifest,
    next: JournalCheckpoint,
    stamp: &str,
    records: &[(u64, UsageRecord)],
    connection: &Connection,
) -> Result<PublishedProjection> {
    #[cfg(test)]
    let mut profile = crate::performance_tests::RecoveryProfile::new("review-projection");
    let prior = JournalCheckpoint {
        sequence: manifest.watermark,
        byte_offset: manifest.journal_byte_offset,
    };
    let slot = ProjectionSlot::reserve(root, manifest)?;
    let mut descriptor =
        load_review_projection(root, manifest)?.unwrap_or_else(|| ReviewProjectionDescriptor {
            version: 1,
            watermark: prior,
            complete_from_sequence: prior.sequence.saturating_add(1),
            operation_id_index_file: None,
            partitions: Vec::new(),
            contribution_fragments: Vec::new(),
            counts_file: None,
            classification_files: Vec::new(),
            dimension_partitions: BTreeMap::new(),
            membership_index_file: None,
            operation_rollup_files: Vec::new(),
            contribution_rollup_files: Vec::new(),
            review_retention_cutoff_at_ms: None,
            retired_operation_rows: 0,
            retired_contribution_rows: 0,
            retention_scan_offset: 0,
            retention_scan_remaining: 0,
            work_assignment_coverage_sequence: None,
            work_assignment_pending_partitions: BTreeSet::new(),
        });
    if descriptor.watermark != prior || next.sequence < prior.sequence {
        return Err(invalid("review projection and manifest frontiers disagree"));
    }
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
    let operation_index = operation_id_index::load(root, &descriptor)?;
    let mut new_addresses = Vec::new();
    let mut cached_counts = if manifest.review_counts_watermark == Some(prior.sequence) {
        manifest.review_counts.clone()
    } else {
        read_review_counts_map(root, &descriptor)?
    };
    let mut updates = BTreeMap::<String, Vec<(u64, &UsageRecord)>>::new();
    #[cfg(test)]
    profile.mark("descriptor-and-cached-counts");
    let mut contributions = Vec::new();
    let mut classifications = Vec::new();
    for (sequence, record) in records {
        if *sequence <= prior.sequence || *sequence > next.sequence {
            return Err(invalid("review fact lies outside publication frontier"));
        }
        contributions.push(ReviewContribution::from_fact(*sequence, record));
        if lifecycle(record).is_some() {
            let id = record
                .operation_id
                .as_ref()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| invalid("operation lifecycle has no operation id"))?;
            updates
                .entry(id.clone())
                .or_default()
                .push((*sequence, record));
        }
        if record.event.as_deref() == Some("classification_correction") {
            classifications.push(ReviewClassification {
                record_id: record.id.clone(),
                operation_id: record
                    .operation_id
                    .clone()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| invalid("classification correction has no operation id"))?,
                source_sequence: *sequence,
                observed_at_ms: record.effective_observed_at_ms(),
                phase: record.phase.clone(),
                activity: record.activity.clone(),
                classification: record.classification.clone(),
            });
        }
    }
    let mut counts =
        ReviewCountsUpdate::new(root, descriptor.clone(), &classifications, connection);
    let mut partitions = descriptor
        .partitions
        .into_iter()
        .map(|partition| (partition.partition, partition))
        .collect::<BTreeMap<_, _>>();
    let addresses = find_addresses(
        root,
        &partitions,
        updates.keys().cloned().collect(),
        operation_index.as_ref(),
        connection,
        || Ok(()),
    )?;
    #[cfg(test)]
    profile.mark("operation-address-lookup");
    if operation_index
        .as_ref()
        .is_some_and(|index| index.runs.len() >= crate::id_index::MAX_ID_RUNS)
        && updates.keys().any(|id| !addresses.contains_key(id))
    {
        return Err(StorageError::OperationIndexAtCapacity);
    }
    let mut affected = BTreeMap::<u64, Vec<(u64, &UsageRecord)>>::new();
    for (id, mut facts) in updates {
        facts.sort_by_key(|(sequence, _)| *sequence);
        let first = addresses.get(&id).copied().unwrap_or(facts[0].0);
        let partition = first
            .checked_sub(1)
            .ok_or_else(|| invalid("zero operation sequence"))?
            / REVIEW_PARTITION_SIZE;
        affected.entry(partition).or_default().extend(facts);
    }
    let mut replaced_operation_files = Vec::new();
    let mut changed_membership_files = Vec::new();
    for (partition, mut facts) in affected {
        let mut states = BTreeMap::<String, ReviewOperation>::new();
        if let Some(previous) = partitions.get(&partition) {
            replaced_operation_files.push(previous.file.clone());
            let source = parquet_source(root, std::slice::from_ref(&previous.file))?;
            for state in query_rows_with_provenance::<ReviewOperation>(
                connection,
                &format!("SELECT * FROM {source}"),
                REVIEW_PARTITION_SIZE as usize,
            )? {
                if state.first_sequence == 0
                    || (state.first_sequence - 1) / REVIEW_PARTITION_SIZE != partition
                    || states.insert(state.operation_id.clone(), state).is_some()
                {
                    return Err(invalid("invalid operation partition identity"));
                }
            }
            if states.len() != previous.operation_count as usize {
                return Err(invalid("operation partition count mismatch"));
            }
        }
        let before = states.values().cloned().collect::<Vec<_>>();
        facts.sort_by_key(|(sequence, _)| *sequence);
        for (sequence, fact) in facts {
            let id = fact
                .operation_id
                .as_ref()
                .ok_or_else(|| invalid("validated lifecycle identity is missing"))?;
            if let Some(state) = states.get_mut(id) {
                state.merge(sequence, fact)?;
            } else {
                if addresses.contains_key(id) {
                    return Err(invalid("indexed operation missing from its partition"));
                }
                let state = ReviewOperation::from_fact(sequence, fact)?;
                new_addresses.push(OperationIdEntry {
                    operation_id: id.clone(),
                    first_sequence: state.first_sequence,
                });
                states.insert(id.clone(), state);
            }
        }
        if states.len() > REVIEW_PARTITION_SIZE as usize {
            return Err(invalid("operation partition exceeds fixed capacity"));
        }
        let mut rows = states.into_values().collect::<Vec<_>>();
        match crate::assign_work_dimensions(root, &mut rows, records) {
            crate::WorkAssignmentCoverage::Complete => {
                descriptor
                    .work_assignment_pending_partitions
                    .remove(&partition);
            }
            crate::WorkAssignmentCoverage::Unavailable => {
                descriptor
                    .work_assignment_pending_partitions
                    .insert(partition);
            }
        }
        let dimensions = rows
            .iter()
            .flat_map(|row| {
                [
                    ("account", row.account_id.as_deref()),
                    ("thread", row.thread_id.as_deref()),
                    ("repository", row.repository_id.as_deref()),
                    ("model", row.model.as_deref()),
                ]
                .into_iter()
                .filter_map(|(kind, id)| id.map(|id| (kind, id)))
            })
            // Borrow repeated labels until deduplication, then own only the
            // unique keys before sorting the operation rows below.
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|(kind, id)| format!("{kind}:{id}"))
            .collect::<Vec<_>>();
        counts.replace_operations(&before, &rows)?;
        rows.sort_by(|a, b| {
            (&a.repository_id, a.started_at_ms, &a.operation_id).cmp(&(
                &b.repository_id,
                b.started_at_ms,
                &b.operation_id,
            ))
        });
        let file = format!("review-operation-{stamp}-{partition:020}.parquet");
        let membership_file = format!("review-membership-{stamp}-{partition:020}.parquet");
        write_operation_rows(root, &file, &rows)?;
        let operation_index_file = if let Some(previous) = partitions.get(&partition)
            && previous.operation_count as usize == rows.len()
        {
            previous.operation_index_file.clone()
        } else {
            let index_file = format!("review-operation-index-{stamp}-{partition:020}.parquet");
            let mut addresses = rows
                .iter()
                .map(|row| OperationAddress {
                    operation_id: row.operation_id.clone(),
                    first_sequence: row.first_sequence,
                })
                .collect::<Vec<_>>();
            addresses.sort_by(|a, b| a.operation_id.cmp(&b.operation_id));
            write_rows(root, &index_file, &addresses, OPERATION_INDEX_COLUMNS)?;
            index_file
        };
        let bounds = write_membership(
            root,
            &membership_file,
            &file,
            rows.iter().map(|row| IndexedInterval {
                account_id: row.account_id.as_deref(),
                thread_id: row.thread_id.as_deref(),
                repository_id: row.repository_id.as_deref(),
                model: row.model.as_deref(),
                start: row.started_at_ms,
                end: row.ended_at_ms,
            }),
        )?;
        changed_membership_files.push(membership_file.clone());
        partitions.insert(
            partition,
            ReviewPartition {
                partition,
                file,
                operation_index_file,
                membership_file,
                operation_count: rows.len() as u32,
                open_operations: rows.iter().filter(|row| !row.terminal_observed).count() as u32,
                bounds,
                operation_id_bloom: if operation_index.is_some() {
                    Vec::new()
                } else {
                    operation_bloom(&rows)
                },
                // A removed partition may reappear before the journal leaves
                // its sequence range. Older run addresses must stay retired.
                operation_sequences: partitions
                    .get(&partition)
                    .map_or(
                        partition * REVIEW_PARTITION_SIZE < prior.sequence,
                        |previous| previous.operation_sequences.is_some(),
                    )
                    .then(|| operation_id_index::live_sequences(&rows)),
            },
        );
        for values in descriptor.dimension_partitions.values_mut() {
            values.retain(|value| *value != partition);
        }
        for dimension in dimensions {
            descriptor
                .dimension_partitions
                .entry(dimension)
                .or_default()
                .push(partition);
        }
    }
    descriptor.partitions = partitions.into_values().collect();
    #[cfg(test)]
    profile.mark("changed-operation-partitions");
    for values in descriptor.dimension_partitions.values_mut() {
        values.sort_unstable();
        values.dedup();
    }
    if !descriptor.partitions.is_empty()
        && (!changed_membership_files.is_empty() || descriptor.membership_index_file.is_none())
    {
        let membership_index_file = format!("review-membership-index-{stamp}.parquet");
        // A retention pass invalidates the combined index. Use the same
        // statement budget for the complete rebuild and for late changes
        // touching many older partitions. Small updates stay lazy.
        if descriptor.membership_index_file.is_none() {
            changed_membership_files = descriptor
                .partitions
                .iter()
                .map(|partition| partition.membership_file.clone())
                .collect();
        }
        let inputs = crate::report_batches::Inputs {
            connection,
            root,
            cancellation: None,
        };
        let additions = inputs.source(
            "membership_changes",
            &changed_membership_files,
            &crate::report_query::sql_columns(crate::review_storage::MEMBERSHIP_COLUMNS),
        )?;
        let source = if let Some(previous) = &descriptor.membership_index_file {
            let previous = parquet_source(root, std::slice::from_ref(previous))?;
            let mut retained = format!("SELECT * FROM {previous}");
            if !replaced_operation_files.is_empty() {
                let replaced = replaced_operation_files
                    .iter()
                    .map(|file| quoted(file))
                    .collect::<Vec<_>>()
                    .join(", ");
                retained.push_str(&format!(" WHERE segment_file NOT IN ({replaced})"));
            }
            format!("{retained} UNION ALL BY NAME {additions}")
        } else {
            additions
        };
        crate::review_storage::write_query(connection, root, &membership_index_file, &source)?;
        descriptor.membership_index_file = Some(membership_index_file);
    }
    #[cfg(test)]
    profile.mark("combined-membership-index");
    descriptor.counts_file = counts.finish(stamp, &mut cached_counts)?;
    #[cfg(test)]
    profile.mark("operation-counts");
    let mut contribution = None;
    if !contributions.is_empty() {
        contributions.sort_by(|a, b| {
            (&a.repository_id, a.observed_at_ms, &a.record_id).cmp(&(
                &b.repository_id,
                b.observed_at_ms,
                &b.record_id,
            ))
        });
        let file = format!("review-contribution-{stamp}.parquet");
        let membership_file = format!("review-contribution-membership-{stamp}.parquet");
        write_rows(root, &file, &contributions, CONTRIBUTION_COLUMNS)?;
        let bounds = write_membership(
            root,
            &membership_file,
            &file,
            contributions.iter().map(|row| IndexedInterval {
                account_id: row.account_id.as_deref(),
                thread_id: row.thread_id.as_deref(),
                repository_id: row.repository_id.as_deref(),
                model: row.model.as_deref(),
                start: Some(row.observed_at_ms),
                end: Some(row.observed_at_ms),
            }),
        )?;
        let min_observed_at_ms = bounds
            .min_started_at_ms
            .ok_or_else(|| invalid("contribution membership has no start bound"))?;
        let max_ended_at_ms = bounds
            .max_ended_at_ms
            .ok_or_else(|| invalid("contribution membership has no end bound"))?;
        contribution = Some(file.clone());
        descriptor
            .contribution_fragments
            .push(ReviewContributionFragment {
                file,
                membership_file,
                min_observed_at_ms,
                max_observed_at_ms: max_ended_at_ms,
            });
    }
    if !classifications.is_empty() {
        classifications.sort_by(|a, b| {
            (&a.operation_id, a.source_sequence).cmp(&(&b.operation_id, b.source_sequence))
        });
        let file = format!("review-classification-{stamp}.parquet");
        write_rows(root, &file, &classifications, CLASSIFICATION_COLUMNS)?;
        descriptor.classification_files.push(file);
    }
    if let Some(index) = operation_index {
        descriptor.operation_id_index_file = Some(operation_id_index::publish(
            root,
            index,
            next,
            descriptor.retired_operation_rows,
            stamp,
            new_addresses,
        )?);
    }
    descriptor.watermark = next;
    if descriptor.work_assignment_pending_partitions.is_empty() {
        descriptor.work_assignment_coverage_sequence = Some(next.sequence);
    }
    #[cfg(test)]
    profile.mark("contributions-and-classifications");
    let file = slot.write(root, descriptor)?;
    #[cfg(test)]
    profile.mark("descriptor-write");
    Ok(PublishedProjection {
        file,
        counts: cached_counts,
        contribution,
    })
}

#[derive(Deserialize, Serialize)]
struct OperationAddress {
    operation_id: String,
    first_sequence: u64,
}

/// Resolve exact current addresses without decoding operation state or provenance.
pub(crate) fn find_addresses(
    root: &Path,
    partitions: &BTreeMap<u64, ReviewPartition>,
    ids: Vec<String>,
    operation_index: Option<&OperationIdIndex>,
    connection: &Connection,
    check: impl Fn() -> Result<()>,
) -> Result<BTreeMap<String, u64>> {
    if let Some(index) = operation_index {
        return operation_id_index::find_addresses(
            root,
            index,
            partitions,
            &ids.into_iter().collect(),
        );
    }
    #[cfg(test)]
    let mut profile = crate::performance_tests::RecoveryProfile::new("operation-addresses");
    if ids.is_empty() || partitions.is_empty() {
        return Ok(BTreeMap::new());
    }
    // Every partition probes the same bounded batch. Hash each requested ID
    // once rather than rehashing its bytes for every historical partition.
    let hashes = ids.iter().map(|id| id_hash(id)).collect::<Vec<_>>();
    let candidate_partitions = partitions
        .values()
        .filter(|partition| {
            partition.operation_id_bloom.is_empty()
                || hashes
                    .iter()
                    .any(|hash| bloom_maybe_contains(&partition.operation_id_bloom, *hash))
        })
        .collect::<Vec<_>>();
    #[cfg(test)]
    {
        profile.mark("bloom-partition-routing");
        if std::env::var_os("CODEX_USAGE_SCALE_PROFILE_RECOVERY").is_some() {
            eprintln!(
                "usage-recovery-profile {}",
                serde_json::json!({"component":"operation-addresses","stage":"selection",
                    "requestedIds":ids.len(),"candidatePartitions":candidate_partitions.len(),
                    "totalPartitions":partitions.len()})
            );
        }
    }
    if candidate_partitions.is_empty() {
        return Ok(BTreeMap::new());
    }
    let files = candidate_partitions
        .iter()
        .map(|p| p.operation_index_file.clone())
        .collect::<Vec<_>>();
    let candidates = ids
        .iter()
        .map(|id| quoted(id))
        .collect::<Vec<_>>()
        .join(", ");
    let mut rows = Vec::new();
    for batch in parquet_batches(root, &files, &check)? {
        crate::duckdb_connection::reset_external_file_cache(connection)?;
        check()?;
        let source = parquet_source(root, batch)?;
        rows.extend(query_rows::<OperationAddress>(
            connection,
            &format!(
                "SELECT operation_id, first_sequence FROM {source} WHERE operation_id IN ({candidates})"
            ),
            ids.len() - rows.len(),
        )?);
    }
    #[cfg(test)]
    profile.mark("exact-index-query");
    let mut found = BTreeMap::new();
    for row in rows {
        if row.first_sequence == 0
            || !partitions.contains_key(&((row.first_sequence - 1) / REVIEW_PARTITION_SIZE))
            || found.insert(row.operation_id, row.first_sequence).is_some()
        {
            return Err(invalid("conflicting current operation addresses"));
        }
    }
    Ok(found)
}

/// Lookup only the requested canonical states. Id indexes choose current
/// partitions first; at most ids.len() operation rows are decoded into Rust.
pub(crate) fn load_review_operations(
    root: &Path,
    descriptor: &ReviewProjectionDescriptor,
    ids: &BTreeSet<String>,
    connection: &Connection,
) -> Result<Vec<ReviewOperation>> {
    let lookup = resolve_operations(root, descriptor, ids, Some(connection), || Ok(()))?;
    load_review_operations_checked(root, lookup, connection, || Ok(()))
}

/// The exact addresses and canonical files of a single pinned lookup.
/// A global publisher can admit those files before opening the SQL engine.
pub(crate) struct OperationLookup {
    addresses: BTreeMap<String, u64>,
    pub(crate) files: Vec<String>,
}

pub(crate) fn resolve_operations(
    root: &Path,
    descriptor: &ReviewProjectionDescriptor,
    ids: &BTreeSet<String>,
    parquet_fallback: Option<&Connection>,
    check: impl Fn() -> Result<()>,
) -> Result<OperationLookup> {
    check()?;
    let partitions = descriptor
        .partitions
        .iter()
        .cloned()
        .map(|partition| (partition.partition, partition))
        .collect::<BTreeMap<_, _>>();
    let addresses = if let Some(index) = operation_id_index::load(root, descriptor)? {
        operation_id_index::find_addresses(root, &index, &partitions, ids)?
    } else {
        find_addresses(
            root,
            &partitions,
            ids.iter().cloned().collect(),
            /*operation_index*/ None,
            parquet_fallback.ok_or_else(|| invalid("missing exact operation-id index"))?,
            check,
        )?
    };
    Ok(OperationLookup::from_addresses(&partitions, addresses))
}

impl OperationLookup {
    pub(crate) fn from_addresses(
        partitions: &BTreeMap<u64, ReviewPartition>,
        addresses: BTreeMap<String, u64>,
    ) -> Self {
        let files = addresses
            .values()
            .map(|first| {
                partitions[&((first - 1) / REVIEW_PARTITION_SIZE)]
                    .file
                    .clone()
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        Self { addresses, files }
    }
}

pub(crate) fn load_review_operations_checked(
    root: &Path,
    lookup: OperationLookup,
    connection: &Connection,
    check: impl Fn() -> Result<()>,
) -> Result<Vec<ReviewOperation>> {
    let OperationLookup { addresses, files } = lookup;
    if addresses.is_empty() {
        return Ok(Vec::new());
    }
    let candidates = addresses
        .keys()
        .map(|id| quoted(id))
        .collect::<Vec<_>>()
        .join(", ");
    let mut rows = Vec::new();
    for batch in parquet_batches(root, &files, &check)? {
        crate::duckdb_connection::reset_external_file_cache(connection)?;
        check()?;
        let source = parquet_source(root, batch)?;
        rows.extend(query_rows_with_provenance::<ReviewOperation>(
            connection,
            &format!("SELECT * FROM {source} WHERE operation_id IN ({candidates})"),
            addresses.len() - rows.len(),
        )?);
    }
    let mut found = BTreeSet::new();
    for row in &rows {
        if addresses.get(&row.operation_id) != Some(&row.first_sequence)
            || !found.insert(row.operation_id.as_str())
        {
            return Err(invalid(
                "operation lookup disagrees with its current id index",
            ));
        }
    }
    if rows.len() != addresses.len() {
        return Err(invalid("operation lookup is missing indexed state"));
    }
    Ok(rows)
}

fn load_descriptor(root: &Path, file: &str) -> Result<std::sync::Arc<ReviewProjectionDescriptor>> {
    static CACHE: crate::metadata_cache::JsonCache<ReviewProjectionDescriptor> =
        crate::metadata_cache::JsonCache::for_snapshot_metadata();
    let path = segment_path(root, file)?;
    let descriptor = CACHE
        .load_with(&path, |bytes| {
            crate::metadata_pages::decode_review(root, bytes)
        })?
        .value;
    validate_descriptor(root, &descriptor)?;
    Ok(descriptor)
}

pub(crate) fn validate_descriptor(
    root: &Path,
    descriptor: &ReviewProjectionDescriptor,
) -> Result<()> {
    if descriptor.version != 1 || descriptor.complete_from_sequence == 0 {
        return Err(invalid("unsupported review projection descriptor"));
    }
    if let Some(file) = &descriptor.operation_id_index_file {
        segment_path(root, file)?;
    }
    let mut previous = None;
    for partition in &descriptor.partitions {
        segment_path(root, &partition.file)?;
        segment_path(root, &partition.operation_index_file)?;
        segment_path(root, &partition.membership_file)?;
        if partition.operation_count == 0
            || partition.operation_count as u64 > REVIEW_PARTITION_SIZE
            || partition.operation_sequences.as_ref().is_some_and(|bits| {
                bits.len() != REVIEW_PARTITION_SIZE as usize / 64
                    || bits.iter().map(|word| word.count_ones()).sum::<u32>()
                        != partition.operation_count
            })
            || partition.open_operations > partition.operation_count
            || previous.is_some_and(|id| id >= partition.partition)
        {
            return Err(invalid("invalid review partition descriptor"));
        }
        previous = Some(partition.partition);
    }
    validate_fragments(root, &descriptor.contribution_fragments)?;
    for file in &descriptor.classification_files {
        segment_path(root, file)?;
    }
    if let Some(file) = &descriptor.counts_file {
        segment_path(root, file)?;
    }
    if let Some(file) = &descriptor.membership_index_file {
        segment_path(root, file)?;
    }
    for file in descriptor
        .operation_rollup_files
        .iter()
        .chain(&descriptor.contribution_rollup_files)
    {
        segment_path(root, file)?;
    }
    Ok(())
}

pub(crate) fn validate_fragments(
    root: &Path,
    fragments: &[ReviewContributionFragment],
) -> Result<()> {
    for fragment in fragments {
        segment_path(root, &fragment.file)?;
        segment_path(root, &fragment.membership_file)?;
        if fragment.min_observed_at_ms > fragment.max_observed_at_ms {
            return Err(invalid("inverted review contribution bounds"));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "review_projection_tests.rs"]
mod tests;
