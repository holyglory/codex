//! The full sweep waits for raw segment and journal readers. Reusable projection
//! slots can be reclaimed independently while those readers are still active.
use std::collections::BTreeSet;
use std::fs::File;
use std::fs::TryLockError;
use std::path::Path;
use std::path::PathBuf;

use crate::JournalCheckpoint;
use crate::ManifestStore;
use crate::Result;
use crate::UsageManifest;
use crate::metadata_cache::Identity;
use crate::metadata_cache::Parsed;
use crate::projection_storage;
use crate::storage_file;

#[derive(Debug)]
pub(crate) struct SnapshotPin {
    _file: File,
    projection: Option<File>,
}

impl SnapshotPin {
    /// Keep raw files and journal offsets stable before opening the manifest.
    /// The publisher can recycle a slot between reading its name and pinning
    /// it, even at the same watermark. Verify the opened manifest's identity
    /// after locking. On a race, prevent pruning for just one fresh read.
    pub(crate) fn load(root: &Path) -> Result<(Self, Parsed<UsageManifest>)> {
        Self::load_using(root, ManifestStore::load_shared)
    }

    pub(crate) fn load_using(
        root: &Path,
        mut load: impl FnMut(&ManifestStore) -> Result<Parsed<UsageManifest>>,
    ) -> Result<(Self, Parsed<UsageManifest>)> {
        let mut pin = Self::acquire(root)?;
        let store = ManifestStore::new(root.join("manifest.json"));
        let mut parsed = load(&store)?;
        if let Some(name) = parsed.value.review_projection_file.as_deref()
            && let Some(slot) = projection_storage::pin(root, name)?
        {
            let current = Identity::for_path(store.path())?;
            if parsed.identity.as_ref() == Some(&current) {
                pin.projection = Some(slot);
            } else {
                drop(slot);
                let _admission = Self::lock(root, projection_storage::ADMISSION_LOCK)?;
                parsed = load(&store)?;
                if let Some(name) = parsed.value.review_projection_file.as_deref() {
                    pin.projection = projection_storage::pin(root, name)?;
                }
            }
        }
        Ok((pin, parsed))
    }

    pub(crate) fn release_projection(&mut self) {
        self.projection = None;
    }

    pub(crate) fn acquire(root: &Path) -> Result<Self> {
        Self::lock(root, ".readers.lock")
    }

    /// Imports and streaming merges need their raw files for many wakes,
    /// but never reopen a prior review descriptor. Keep the full sweep out
    /// without preventing retirement of just the obsolete descriptors.
    pub(crate) fn segments_only(root: &Path) -> Result<Self> {
        Self::lock(root, ".segment-readers.lock")
    }

    fn lock(root: &Path, name: &str) -> Result<Self> {
        let file = storage_file::open_read_write(&root.join(name))?;
        crate::read_cancel::lock_shared(&file)?;
        Ok(Self {
            _file: file,
            projection: None,
        })
    }
}

#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct Reclamation {
    pub files_removed: usize,
    pub journal_rotated: bool,
}

/// Maintenance never waits for an active publisher or a pinned report.
pub(crate) fn reclaim(root: &Path) -> Result<Reclamation> {
    match ReclamationPlan::prepare(root)? {
        Some(plan) => plan.reclaim(),
        None => Ok(Reclamation::default()),
    }
}

/// The inventory closes before we sample the live graph. All producers of
/// immutable names that could appear in that inventory must have finished
/// before admission. Only one sweep may have an outstanding inventory.
pub(crate) struct ReclamationPlan {
    _sweep: File,
    root: PathBuf,
    checkpoint: JournalCheckpoint,
    candidates: Vec<std::fs::DirEntry>,
    retained: BTreeSet<String>,
}

impl ReclamationPlan {
    fn raw_files_idle(root: &Path) -> Result<bool> {
        let readers = storage_file::open_read_write(&root.join(".readers.lock"))?;
        let segments = storage_file::open_read_write(&root.join(".segment-readers.lock"))?;
        for guard in [&readers, &segments] {
            match guard.try_lock() {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => return Ok(false),
                Err(TryLockError::Error(error)) => return Err(error.into()),
            }
        }
        Ok(true)
    }

    pub(crate) fn prepare(root: &Path) -> Result<Option<Self>> {
        let sweep = storage_file::open_read_write(&root.join(".reclamation.lock"))?;
        match sweep.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        // A busy store can contain millions of immutable files. Neither listing
        // them nor deleting unreachable ones requires the publication lock.
        let candidates = if Self::raw_files_idle(root)? {
            match std::fs::read_dir(root.join("segments")) {
                Ok(entries) => Some(entries.collect::<std::io::Result<Vec<_>>>()?),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error.into()),
            }
        } else {
            None
        };
        let publisher = storage_file::open_read_write(&root.join(".snapshot.lock"))?;
        match publisher.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        let manifest = ManifestStore::new(root.join("manifest.json"))
            .load_shared()?
            .value;
        if manifest.snapshot_generation == 0 {
            return Ok(None);
        }
        projection_storage::ProjectionSlot::reclaim(root, &manifest)?;
        let Some(candidates) = candidates else {
            return Ok(None);
        };
        // The pre-scan check was only an optimization. Readers and producers
        // may have started during the inventory. Check again under the lock.
        if !Self::raw_files_idle(root)? {
            return Ok(None);
        }
        // Later publishers use unique names. Freeze the independently updated
        // compaction index and protect the only reusable name before unlocking.
        let compaction = crate::review_compaction::retained_files(root)?;
        let _slot = manifest
            .review_projection_file
            .as_deref()
            .map(|name| projection_storage::pin(root, name))
            .transpose()?;
        drop(publisher);
        let mut retained = retained_files(root, &manifest)?;
        retained.extend(compaction);
        Ok(Some(Self {
            _sweep: sweep,
            root: root.to_path_buf(),
            checkpoint: JournalCheckpoint {
                sequence: manifest.watermark,
                byte_offset: manifest.journal_byte_offset,
            },
            candidates,
            retained,
        }))
    }

    pub(crate) fn reclaim(self) -> Result<Reclamation> {
        let mut result = Reclamation::default();
        for entry in self.candidates {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if !name.starts_with("review-projection-slot-")
                && !self.retained.contains(name)
                && [
                    "segment-",
                    "correction-",
                    "membership-",
                    "lineage-",
                    "record-id-",
                    "review-",
                    "rollup-",
                    "analytics-review-",
                ]
                .iter()
                .any(|prefix| name.starts_with(prefix))
                && entry.file_type()?.is_file()
            {
                std::fs::remove_file(entry.path())?;
                result.files_removed += 1;
            }
        }
        // Newer readers can only need offsets at or beyond this checkpoint.
        let publisher = storage_file::open_read_write(&self.root.join(".snapshot.lock"))?;
        match publisher.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(result),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        result.journal_rotated = crate::journal_rotation::rotate_prefix(
            &self.root.join("events.jsonl"),
            self.checkpoint,
        )?;
        Ok(result)
    }
}

fn retained_files(root: &Path, manifest: &UsageManifest) -> Result<BTreeSet<String>> {
    let mut files = BTreeSet::new();
    files.extend(manifest.segment_files.iter().cloned());
    files.extend(manifest.token_rollup_files.iter().cloned());
    files.extend(manifest.correction_files.iter().cloned());
    files.extend(manifest.membership_file.iter().cloned());
    files.extend(manifest.membership_files.iter().cloned());
    files.extend(manifest.lineage_file.iter().cloned());
    files.extend(manifest.id_index_file.iter().cloned());
    files.extend(manifest.review_projection_file.iter().cloned());
    if let Some(file) = &manifest.id_index_file {
        let index = crate::load_id_index(
            root,
            Some(file),
            JournalCheckpoint {
                sequence: manifest.watermark,
                byte_offset: manifest.journal_byte_offset,
            },
        )?;
        for run in index.runs {
            files.insert(run.data_file);
            files.insert(run.fence_file);
            files.extend(run.bloom_file);
        }
    }
    if let Some(review) = crate::review_projection::load_review_projection_shared(root, manifest)? {
        files.extend(review.operation_id_index_file.iter().cloned());
        if review.operation_id_index_file.is_some()
            && let Some(index) = crate::operation_id_index::load(root, &review)?
        {
            for entry in index.runs {
                files.insert(entry.run.data_file);
                files.insert(entry.run.fence_file);
                files.extend(entry.run.bloom_file);
            }
        }
        files.extend(review.counts_file.iter().cloned());
        files.extend(review.classification_files.iter().cloned());
        files.extend(review.membership_index_file.iter().cloned());
        files.extend(review.operation_rollup_files.iter().cloned());
        files.extend(review.contribution_rollup_files.iter().cloned());
        for partition in &review.partitions {
            files.insert(partition.file.clone());
            files.insert(partition.operation_index_file.clone());
            files.insert(partition.membership_file.clone());
        }
        for fragment in &review.contribution_fragments {
            files.insert(fragment.file.clone());
            files.insert(fragment.membership_file.clone());
        }
    }
    Ok(files)
}
