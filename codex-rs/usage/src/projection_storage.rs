//! Bound obsolete review descriptors independently of the full segment sweep.
//! All three producers reserve and install under .snapshot.lock. A retired
//! name can be reused as soon as its own readers finish. The fixed lock files
//! stay outside segments so unlinking a descriptor never replaces its lock.
use std::fs;
use std::fs::TryLockError;
use std::io;
use std::io::Write;
use std::path::Path;

use crate::Result;
use crate::UsageManifest;
use crate::metadata_pages;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_storage::segment_path;
use crate::storage_file;

const SLOTS: usize = 64;
const GIB: u64 = 1 << 30;
const MAX_RETIRED_BYTES: u64 = GIB;
const FREE_RESERVE: u64 = GIB;
pub(crate) const ADMISSION_LOCK: &str = ".projection-admission.lock";

pub(crate) fn check_reserve(root: &Path, bytes: u64) -> Result<()> {
    check_space(available_space(root)?, bytes)
}

fn check_space(available: u64, bytes: u64) -> Result<()> {
    if available < FREE_RESERVE.saturating_add(bytes) {
        return Err(
            io::Error::new(io::ErrorKind::StorageFull, "usage projection disk reserve").into(),
        );
    }
    Ok(())
}

fn slot_lock(root: &Path, index: usize) -> Result<fs::File> {
    storage_file::open_read_write(&root.join(format!(".review-projection-slot-{index:02}.pin")))
}

/// Unique names outside the fixed slots are covered by the full sweep's
/// reader lock. Never derive an arbitrary lock path from manifest contents.
pub(crate) fn pin(root: &Path, name: &str) -> Result<Option<fs::File>> {
    let Some(index) = name
        .strip_prefix("review-projection-slot-")
        .and_then(|suffix| suffix.strip_suffix(".json"))
        .and_then(|digits| digits.parse::<usize>().ok())
        .filter(|index| *index < SLOTS)
    else {
        return Ok(None);
    };
    let file = slot_lock(root, index)?;
    crate::read_cancel::lock_shared(&file)?;
    Ok(Some(file))
}

pub(crate) struct ProjectionSlot {
    name: String,
    manifest_bytes: u64,
}

struct Inventory {
    vacant: Option<String>,
    retired_bytes: u64,
    current_bytes: u64,
    page_bytes: u64,
}

impl ProjectionSlot {
    /// Also run on an idle maintenance pass, when no subsequent publication
    /// would otherwise notice the departure of an old reader.
    pub(crate) fn reclaim(root: &Path, manifest: &UsageManifest) -> Result<()> {
        Self::prune(root, manifest).map(|_| ())
    }

    fn prune(root: &Path, manifest: &UsageManifest) -> Result<Inventory> {
        let current = manifest.review_projection_file.as_deref();
        let mut retained = Vec::new();
        let current_bytes = if let Some(file) = current {
            let path = segment_path(root, file)?;
            let bytes = fs::metadata(&path)?.len();
            retained.push(path);
            bytes
        } else {
            0
        };
        let mut vacant = None;
        let mut retired = Vec::new();
        let mut bytes = 0u64;
        for index in 0..SLOTS {
            let name = format!("review-projection-slot-{index:02}.json");
            if current == Some(&name) {
                continue;
            }
            match fs::symlink_metadata(root.join("segments").join(&name)) {
                Ok(metadata) if metadata.is_file() => {
                    retired.push((index, name, metadata.len()));
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    vacant.get_or_insert(name);
                }
                Err(error) => return Err(error.into()),
            }
        }
        // A reader that lost an admission race can briefly close pruning while
        // it pins a fresh manifest. Neither this guard nor any slot is waited on.
        if !retired.is_empty() {
            let admission = storage_file::open_read_write(&root.join(ADMISSION_LOCK))?;
            let prune = match admission.try_lock() {
                Ok(()) => true,
                Err(TryLockError::WouldBlock) => false,
                Err(TryLockError::Error(error)) => return Err(error.into()),
            };
            for (index, name, len) in retired {
                if prune {
                    let pin = slot_lock(root, index)?;
                    match pin.try_lock() {
                        Ok(()) => {
                            fs::remove_file(root.join("segments").join(&name))?;
                            vacant.get_or_insert(name);
                            continue;
                        }
                        Err(TryLockError::WouldBlock) => {}
                        Err(TryLockError::Error(error)) => return Err(error.into()),
                    }
                }
                retained.push(root.join("segments").join(name));
                bytes = bytes.saturating_add(len);
            }
        }
        // Defer traversal of oversized pinned inputs until their readers
        // leave. No additional page can be admitted in the meantime.
        let page_bytes = if bytes != 0 && bytes.saturating_add(current_bytes) > MAX_RETIRED_BYTES {
            0
        } else {
            metadata_pages::sweep(&root.join(metadata_pages::REVIEW_PAGES), &retained)?
        };
        Ok(Inventory {
            vacant,
            retired_bytes: bytes,
            current_bytes,
            page_bytes,
        })
    }

    /// Call before producing any sidecars. Account for the current descriptor
    /// becoming obsolete on commit, even if a reader arrives during the write.
    pub(crate) fn reserve(root: &Path, manifest: &UsageManifest) -> Result<Self> {
        let Inventory {
            vacant,
            retired_bytes: bytes,
            current_bytes,
            page_bytes,
        } = Self::prune(root, manifest)?;
        // Allow one replacement of a live descriptor larger than the normal
        // budget. Further replacements wait for that predecessor to retire.
        if bytes != 0
            && bytes
                .saturating_add(current_bytes)
                .saturating_add(page_bytes)
                > MAX_RETIRED_BYTES
        {
            return Err(
                io::Error::new(io::ErrorKind::StorageFull, "usage projection byte limit").into(),
            );
        }
        let name = vacant.ok_or_else(|| {
            io::Error::new(io::ErrorKind::StorageFull, "usage projection slot limit")
        })?;
        let manifest_bytes = match fs::metadata(root.join("manifest.json")) {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error.into()),
        };
        let slot = Self {
            name,
            manifest_bytes,
        };
        slot.check_space(available_space(root)?, current_bytes)?;
        Ok(slot)
    }

    fn check_space(&self, available: u64, bytes: u64) -> Result<()> {
        check_space(available, self.manifest_bytes.saturating_add(bytes))
    }

    pub(crate) fn write(
        self,
        root: &Path,
        mut descriptor: ReviewProjectionDescriptor,
    ) -> Result<String> {
        // All three writers can carry unchanged partitions from a previous
        // snapshot. Only the Parquet fallback uses partition Bloom words.
        // Drop them on this publication's owned copy, preserving the exact
        // live sequence bitmaps used by the global operation index.
        if descriptor.operation_id_index_file.is_some() {
            for partition in &mut descriptor.partitions {
                partition.operation_id_bloom = Vec::new();
            }
        }
        let mut encoded = metadata_pages::encode_review(root, descriptor)?;
        encoded.push(b'\n');
        self.check_space(available_space(root)?, encoded.len() as u64)?;
        let path = segment_path(root, &self.name)?;
        let mut file = storage_file::create_new(&path)?;
        if let Err(error) = file.write_all(&encoded).and_then(|()| file.sync_all()) {
            drop(file);
            let _ = fs::remove_file(path);
            return Err(error.into());
        }
        Ok(self.name)
    }
}

#[cfg(unix)]
fn available_space(root: &Path) -> io::Result<u64> {
    let stats = rustix::fs::statvfs(root)?;
    if stats.f_files > 0 && stats.f_favail == 0 {
        return Ok(0);
    }
    Ok(stats.f_bavail.saturating_mul(stats.f_frsize))
}

#[cfg(windows)]
fn available_space(root: &Path) -> io::Result<u64> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let path: Vec<u16> = root.as_os_str().encode_wide().chain([0]).collect();
    let mut available = 0;
    // SAFETY: path is nul-terminated, available is writable, other outputs are optional.
    if unsafe {
        GetDiskFreeSpaceExW(
            path.as_ptr(),
            &mut available,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(available)
}

#[cfg(test)]
#[path = "projection_storage_tests.rs"]
pub(crate) mod tests;
