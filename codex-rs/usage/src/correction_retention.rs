//! Bounded correction retirement with scan progress separate from snapshot work.
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::io::Write;
use std::path::Path;

use crate::ManifestStore;
use crate::Result;
use crate::UsageManifest;
use crate::detail_retention::segment_hour;
use crate::detail_retention::stamp;
use crate::reader_query::query_error;
use crate::reader_query::quoted;
use crate::report_query::foreground_tail;
use crate::review_storage::parquet_batches;
use crate::review_storage::segment_path;
use crate::segment::ParquetCorrectionSegmentCodec;
use crate::segment::UsageCorrectionSegment;
use crate::storage_file;

const MAX_CACHED_FILES: usize = 16;
const MAX_BLOCKER_FILES: usize = 256;

/// A worker-owned bounded cache skips queries while the same immutable target
/// files still protect every correction in a previously checked sidecar.
#[derive(Default)]
pub(crate) struct Maintenance {
    protected: VecDeque<ProtectedFile>,
}

struct ProtectedFile {
    correction: String,
    blockers: BTreeSet<String>,
}

#[derive(Clone, Copy)]
enum Change {
    Cursor,
    Detail,
}

impl Maintenance {
    /// Inspect at most 32 file names and one bounded capture sidecar. Cursor
    /// movement persists without reporting retirement or advancing generation.
    pub(crate) fn step(&mut self, root: &Path) -> Result<bool> {
        let (mut pin, parsed) = crate::reclamation::SnapshotPin::load(root)?;
        let store = ManifestStore::new(root.join("manifest.json"));
        let source = parsed.value;
        let Some(cutoff) = source.raw_admission_cutoff_at_ms else {
            return Ok(false);
        };
        let count = source.correction_files.len();
        if count == 0 {
            self.protected.clear();
            return Ok(false);
        }
        let start = source.correction_retention_scan_offset % count;
        let scanned = count.min(32);
        let selected = (0..scanned)
            .map(|offset| (start + offset) % count)
            .find(|index| {
                segment_hour(&source.correction_files[*index], "correction-").is_some_and(|hour| {
                    hour.saturating_mul(1_000).saturating_add(3_600_000) <= cutoff
                })
            });
        let mut candidate = source.as_ref().clone();
        candidate.correction_retention_scan_offset =
            selected.map_or((start + scanned) % count, |i| (i + 1) % count);
        let Some(index) = selected else {
            return install_candidate(root, &store, &source, candidate, Change::Cursor);
        };
        let file = &source.correction_files[index];
        let review = crate::review_projection::load_review_projection_shared(root, &source)?;
        pin.release_projection();
        let review_files = review
            .iter()
            .flat_map(|projection| &projection.contribution_fragments)
            .map(|fragment| fragment.file.as_str())
            .collect::<Vec<_>>();
        let raw_files = source
            .segment_files
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        self.protected
            .retain(|entry| source.correction_files.contains(&entry.correction));
        if let Some(entry) = self
            .protected
            .iter()
            .find(|entry| entry.correction == *file)
        {
            let mut missing = entry.blockers.clone();
            for name in raw_files.iter().chain(&review_files) {
                missing.remove(*name);
            }
            if missing.is_empty() {
                return install_candidate(root, &store, &source, candidate, Change::Cursor);
            }
        }
        let segment = ParquetCorrectionSegmentCodec
            .decode_corrections(&std::fs::read(segment_path(root, file)?)?)?;
        let target_count = segment
            .corrections()
            .iter()
            .map(|row| &row.record_id)
            .collect::<BTreeSet<_>>()
            .len();
        let connection = crate::duckdb_connection::open_read_in_memory(
            crate::duckdb_connection::ReadBudget::Raw,
        )
        .map_err(query_error)?;
        let targets = foreground_tail(
            &connection,
            "correction_targets",
            &[("record_id", "VARCHAR")],
            segment.corrections(),
        )?;
        let mut retained_targets = BTreeSet::new();
        let mut blockers = BTreeSet::new();
        for (column, files) in [("id", &raw_files), ("record_id", &review_files)] {
            if files.is_empty() || retained_targets.len() == target_count {
                continue;
            }
            for batch in parquet_batches(root, files, crate::read_cancel::check)? {
                crate::duckdb_connection::reset_external_file_cache(&connection)?;
                let paths = batch
                    .iter()
                    .map(|file| Ok(quoted(&segment_path(root, file)?.to_string_lossy())))
                    .collect::<Result<Vec<_>>>()?
                    .join(", ");
                let mut statement = connection.prepare(&format!(
                    "SELECT {column}, min(filename) FROM read_parquet([{paths}], union_by_name=true, filename=true) \
                     WHERE {column} IN ({targets}) GROUP BY {column}"
                )).map_err(query_error)?;
                let rows = statement
                    .query_map([], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(query_error)?;
                for row in rows {
                    let (id, path) = row.map_err(query_error)?;
                    // One live witness per target suffices. If it disappears,
                    // probe both pinned inputs again before retiring the target.
                    if !retained_targets.insert(id) || blockers.len() > MAX_BLOCKER_FILES {
                        continue;
                    }
                    let file = Path::new(&path)
                        .file_name()
                        .and_then(|name| name.to_str())
                        .ok_or_else(|| {
                            crate::StorageError::InvalidData(
                                "correction target file has no name".into(),
                            )
                        })?;
                    blockers.insert(file.to_string());
                }
                if retained_targets.len() == target_count {
                    break;
                }
            }
        }
        let mut retained = Vec::new();
        for correction in segment.corrections() {
            if retained_targets.contains(&correction.record_id)
                && !source.expired_correction_ids.contains(&correction.id)
            {
                retained.push(correction.clone());
                continue;
            }
            if candidate.pending_corrections.contains(&correction.id) {
                candidate.unapplied_retention_corrections = candidate
                    .unapplied_retention_corrections
                    .checked_add(1)
                    .ok_or_else(|| {
                        crate::StorageError::InvalidData("expired correction count overflow".into())
                    })?;
                candidate
                    .pending_corrections
                    .retain(|id| id != &correction.id);
            }
            candidate.applied_correction_ids.remove(&correction.id);
            candidate.expired_correction_ids.remove(&correction.id);
        }
        if retained.len() == segment.corrections().len() {
            if blockers.len() <= MAX_BLOCKER_FILES {
                self.protected.retain(|entry| entry.correction != *file);
                self.protected.push_back(ProtectedFile {
                    correction: file.clone(),
                    blockers,
                });
                if self.protected.len() > MAX_CACHED_FILES {
                    self.protected.pop_front();
                }
            }
            return install_candidate(root, &store, &source, candidate, Change::Cursor);
        }
        if retained.is_empty() {
            candidate.correction_files.remove(index);
        } else {
            let replacement = format!("correction-{}-{}.parquet", stamp(), segment.hour_start());
            let rows = UsageCorrectionSegment::new(segment.hour_start(), retained)?;
            let path = segment_path(root, &replacement)?;
            let mut output = storage_file::create_new(&path)?;
            output.write_all(&ParquetCorrectionSegmentCodec.encode_corrections(&rows)?)?;
            output.sync_all()?;
            storage_file::finish_generated(&path)?;
            candidate.correction_files[index] = replacement;
        }
        candidate.summaries_include_corrections = candidate.pending_corrections.is_empty();
        install_candidate(root, &store, &source, candidate, Change::Detail)
    }
}

fn install_candidate(
    root: &Path,
    store: &ManifestStore,
    source: &UsageManifest,
    mut candidate: UsageManifest,
    change: Change,
) -> Result<bool> {
    if &candidate == source {
        return Ok(false);
    }
    let Some(_lock) = store.lock_if_current(source)? else {
        return Ok(false);
    };
    match change {
        Change::Cursor => {
            store.save_in_place(&mut candidate)?;
            Ok(false)
        }
        Change::Detail => {
            #[cfg(unix)]
            std::fs::File::open(root.join("segments"))?.sync_all()?;
            candidate.mark_snapshot(candidate.watermark, candidate.freshness);
            store.save_if_drained(&mut candidate)
        }
    }
}
