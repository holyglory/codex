//! Large snapshots share immutable pages. The manifest or projection descriptor
//! is still the sole commit point. A reader never follows another snapshot, and
//! a crash can leave only unreachable pages, collected before the next write.
use std::collections::BTreeSet;
use std::fs;
use std::fs::TryLockError;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::MANIFEST_FORMAT_VERSION;
use crate::Result;
use crate::UsageManifest;
use crate::projection_storage::check_reserve;
use crate::review_projection::ReviewContributionFragment;
use crate::review_projection::ReviewPartition;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_state::invalid;
use crate::storage_file;

const PAGED_MANIFEST: u32 = 4;
const PAGED_REVIEW: u32 = 2;
const ROWS: usize = 2048;
const PARTITIONS: usize = 8;
pub(crate) const MANIFEST_PAGES: &str = "manifest-pages";
pub(crate) const REVIEW_PAGES: &str = "review-pages";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Index {
    metadata_pages: Vec<Vec<String>>,
}

/// Retirement must distinguish a small inline snapshot from an incomplete
/// paged header. A malformed header never authorizes deleting any pages.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct References {
    #[serde(alias = "formatVersion")]
    version: u32,
    metadata_pages: Option<Vec<Vec<String>>>,
}

#[derive(Serialize)]
struct Document<'a, T> {
    #[serde(flatten)]
    index: Index,
    #[serde(flatten)]
    header: &'a T,
}

struct Writer {
    directory: PathBuf,
    index: Index,
    written: bool,
}

impl Writer {
    fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            index: Index {
                metadata_pages: Vec::new(),
            },
            written: false,
        }
    }

    /// Boundaries depend on stable row keys, so a deletion near the beginning
    /// does not shift every subsequent page. The hash here only selects cuts.
    fn push<T: Serialize>(
        &mut self,
        rows: &[T],
        target: usize,
        key: impl Fn(&T) -> &str,
    ) -> Result<()> {
        let mut pages = Vec::new();
        let mut start = 0;
        for (i, row) in rows.iter().enumerate() {
            let count = i + 1 - start;
            if i + 1 < rows.len() && count < 2 * target {
                let mut hash = DefaultHasher::new();
                key(row).hash(&mut hash);
                if hash.finish() & (target as u64 - 1) != 0 {
                    continue;
                }
            }
            let bytes = serde_json::to_vec(&rows[start..=i])?;
            start = i + 1;
            let name = blake3::hash(&bytes).to_hex().to_string();
            let path = self.directory.join(&name);
            match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.is_file() && metadata.len() == bytes.len() as u64 => {}
                Ok(_) => return Err(invalid("invalid immutable usage page")),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    let root = self
                        .directory
                        .parent()
                        .ok_or_else(|| invalid("missing usage root"))?;
                    check_reserve(root, bytes.len() as u64)?;
                    let mut file = storage_file::create_new(&path)?;
                    file.write_all(&bytes)?;
                    file.sync_all()?;
                    self.written = true;
                }
                Err(error) => return Err(error.into()),
            }
            pages.push(name);
        }
        self.index.metadata_pages.push(pages);
        Ok(())
    }

    fn finish(self, header: &impl Serialize) -> Result<Vec<u8>> {
        #[cfg(unix)]
        if self.written {
            fs::File::open(&self.directory)?.sync_all()?;
            fs::File::open(
                self.directory
                    .parent()
                    .ok_or_else(|| invalid("missing usage root"))?,
            )?
            .sync_all()?;
        }
        Ok(serde_json::to_vec(&Document {
            index: self.index,
            header,
        })?)
    }
}

fn verified_page(directory: &Path, name: &str) -> Result<Vec<u8>> {
    crate::read_cancel::check()?;
    let hash = blake3::Hash::from_hex(name).map_err(|_| invalid("invalid usage page name"))?;
    let path = directory.join(name);
    if !fs::symlink_metadata(&path)?.is_file() {
        return Err(invalid("invalid usage page type"));
    }
    let bytes = fs::read(&path)?;
    if blake3::hash(&bytes) != hash {
        return Err(invalid("usage page checksum mismatch"));
    }
    Ok(bytes)
}

// The same Bloom filters and membership bitmaps survive many publications.
// Recheck the page digest even on a hit. Cache only the last snapshot's parsed
// partitions and never hold the cache lock while accessing the filesystem.
fn routing_pages(directory: &Path, names: &[String]) -> Result<Vec<ReviewPartition>> {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::Mutex;

    type Pages = BTreeMap<String, Arc<Vec<ReviewPartition>>>;
    static CACHE: std::sync::LazyLock<Mutex<Arc<Pages>>> =
        std::sync::LazyLock::new(|| Mutex::new(Arc::new(BTreeMap::new())));
    const MAX_BYTES: usize = 32 << 20;
    let previous = CACHE.lock().ok().map(|cache| Arc::clone(&cache));
    let mut next = Pages::new();
    let mut total = 0_usize;
    let mut result = Vec::new();
    for name in names {
        let bytes = verified_page(directory, name)?;
        let rows = match previous.as_ref().and_then(|pages| pages.get(name)) {
            Some(rows) => Arc::clone(rows),
            None => Arc::new(serde_json::from_slice(&bytes)?),
        };
        result.extend(rows.iter().cloned());
        total = total.saturating_add(bytes.len());
        if total <= MAX_BYTES && next.len() < 512 {
            next.insert(name.clone(), rows);
        }
    }
    if let Ok(mut cache) = CACHE.lock() {
        *cache = Arc::new(next);
    }
    Ok(result)
}

fn read<T: DeserializeOwned>(
    directory: &Path,
    names: &[String],
    size: &mut usize,
) -> Result<Vec<T>> {
    let mut rows = Vec::new();
    for name in names {
        let bytes = verified_page(directory, name)?;
        *size = size.saturating_add(bytes.len());
        rows.extend(serde_json::from_slice::<Vec<T>>(&bytes)?);
    }
    Ok(rows)
}

/// Only the snapshot writer collects pages. All surviving descriptors (including
/// independently pinned ones) contribute to the union. Charge shared pages once.
pub(crate) fn sweep(directory: &Path, headers: &[PathBuf]) -> Result<u64> {
    if !directory.try_exists()? {
        return Ok(0);
    }
    let mut retained = BTreeSet::new();
    for path in headers {
        let input = io::BufReader::new(fs::File::open(path)?);
        let header: References = serde_json::from_reader(input)?;
        let expected = match (
            directory.file_name().and_then(|s| s.to_str()),
            header.version,
        ) {
            (Some(REVIEW_PAGES), 1) | (Some(MANIFEST_PAGES), MANIFEST_FORMAT_VERSION) => 0,
            (Some(REVIEW_PAGES), PAGED_REVIEW) => 2,
            (Some(MANIFEST_PAGES), PAGED_MANIFEST) => 3,
            _ => return Err(invalid("unknown usage page owner")),
        };
        let pages = header.metadata_pages.unwrap_or_default();
        if pages.len() != expected {
            return Err(invalid("incomplete usage page references"));
        }
        for name in pages.into_iter().flatten() {
            blake3::Hash::from_hex(&name).map_err(|_| invalid("invalid usage page reference"))?;
            retained.insert(name);
        }
    }
    let mut live_bytes = 0u64;
    let mut obsolete = Vec::new();
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if blake3::Hash::from_hex(name).is_err() || !entry.file_type()?.is_file() {
            continue;
        }
        if retained.remove(name) {
            live_bytes = live_bytes.saturating_add(entry.metadata()?.len());
        } else {
            obsolete.push(entry.path());
        }
    }
    if !retained.is_empty() {
        return Err(invalid("missing live usage page"));
    }
    for path in obsolete {
        fs::remove_file(path)?;
    }
    Ok(live_bytes)
}

pub(crate) fn encode_review(
    root: &Path,
    mut review: ReviewProjectionDescriptor,
) -> Result<Vec<u8>> {
    if review.contribution_fragments.len() < ROWS && review.partitions.len() < PARTITIONS {
        return Ok(serde_json::to_vec(&review)?);
    }
    let mut writer = Writer::new(root.join(REVIEW_PAGES));
    writer.push(&review.contribution_fragments, ROWS, |f| &f.file)?;
    writer.push(&review.partitions, PARTITIONS, |p| &p.file)?;
    review.partitions.clear();
    review.contribution_fragments.clear();
    review.version = PAGED_REVIEW;
    writer.finish(&review)
}

pub(crate) fn decode_review(
    root: &Path,
    bytes: &[u8],
) -> Result<(ReviewProjectionDescriptor, usize)> {
    let mut review: ReviewProjectionDescriptor = serde_json::from_slice(bytes)?;
    let mut size = bytes.len();
    if review.version == PAGED_REVIEW {
        let index: Index = serde_json::from_slice(bytes)?;
        let [contributions, partitions] = index.metadata_pages.as_slice() else {
            return Err(invalid("invalid review page index"));
        };
        let directory = root.join(REVIEW_PAGES);
        review.contribution_fragments = read(&directory, contributions, &mut size)?;
        review.partitions = read(&directory, partitions, &mut size)?;
        review.version = 1;
    }
    Ok((review, size))
}

/// Check the pinned header and operation references first. An accelerator
/// can prove coverage against the page digests without expanding every
/// individual contribution filename in a long-lived store.
pub(crate) fn review_header(
    root: &Path,
    file: &str,
) -> Result<(ReviewProjectionDescriptor, Vec<String>)> {
    let path = crate::review_storage::segment_path(root, file)?;
    storage_file::protect_existing(&path)?;
    let bytes = fs::read(&path)?;
    let mut descriptor: ReviewProjectionDescriptor = serde_json::from_slice(&bytes)?;
    let mut pages = Vec::new();
    if descriptor.version == PAGED_REVIEW {
        let index: Index = serde_json::from_slice(&bytes)?;
        let [contributions, partitions] = index.metadata_pages.as_slice() else {
            return Err(invalid("invalid review page index"));
        };
        descriptor.partitions = routing_pages(&root.join(REVIEW_PAGES), partitions)?;
        descriptor.version = 1;
        pages.clone_from(contributions);
    }
    crate::review_projection::validate_descriptor(root, &descriptor)?;
    Ok((descriptor, pages))
}

pub(crate) fn review_fragments(
    root: &Path,
    names: &[String],
) -> Result<Vec<ReviewContributionFragment>> {
    let mut size = 0;
    let fragments: Vec<ReviewContributionFragment> =
        read(&root.join(REVIEW_PAGES), names, &mut size)?;
    crate::review_projection::validate_fragments(root, &fragments)?;
    Ok(fragments)
}

pub(crate) fn large_manifest(manifest: &UsageManifest) -> bool {
    manifest.format_version == MANIFEST_FORMAT_VERSION
        && (manifest
            .segment_files
            .len()
            .max(manifest.membership_files.len())
            >= ROWS
            || manifest.review_segment_contributions.len() >= ROWS)
}

pub(crate) fn encode_manifest(path: &Path, manifest: &mut UsageManifest) -> Result<Vec<u8>> {
    let root = path
        .parent()
        .ok_or_else(|| invalid("missing manifest directory"))?;
    let directory = root.join(MANIFEST_PAGES);
    if directory.try_exists()? {
        let guard = storage_file::open_read_write(&root.join(".manifest-pages.lock"))?;
        match guard.try_lock() {
            Ok(()) => {
                let headers = path
                    .try_exists()?
                    .then(|| path.to_owned())
                    .into_iter()
                    .collect::<Vec<_>>();
                sweep(&directory, &headers)?;
            }
            Err(TryLockError::WouldBlock) => {}
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
    }
    if !large_manifest(manifest) {
        return Ok(serde_json::to_vec(manifest)?);
    }
    let mut writer = Writer::new(directory);
    writer.push(&manifest.segment_files, ROWS, String::as_str)?;
    writer.push(&manifest.membership_files, ROWS, String::as_str)?;
    let rows = manifest
        .review_segment_contributions
        .iter()
        .collect::<Vec<_>>();
    writer.push(&rows, ROWS, |(key, _)| key.as_str())?;
    // Move the three unbounded lists out for the header, even on a failed write.
    let segments = std::mem::take(&mut manifest.segment_files);
    let memberships = std::mem::take(&mut manifest.membership_files);
    let contributions = std::mem::take(&mut manifest.review_segment_contributions);
    manifest.format_version = PAGED_MANIFEST;
    let encoded = writer.finish(manifest);
    manifest.format_version = MANIFEST_FORMAT_VERSION;
    manifest.segment_files = segments;
    manifest.membership_files = memberships;
    manifest.review_segment_contributions = contributions;
    let bytes = encoded?;
    check_reserve(root, bytes.len() as u64 + 1)?;
    Ok(bytes)
}

pub(crate) fn decode_manifest(path: &Path, bytes: &[u8]) -> Result<(UsageManifest, usize)> {
    let mut manifest: UsageManifest = serde_json::from_slice(bytes)?;
    let mut size = bytes.len();
    if manifest.format_version == PAGED_MANIFEST {
        let index: Index = serde_json::from_slice(bytes)?;
        let [segments, memberships, contributions] = index.metadata_pages.as_slice() else {
            return Err(invalid("invalid manifest page index"));
        };
        let directory = path.with_file_name(MANIFEST_PAGES);
        manifest.segment_files = read(&directory, segments, &mut size)?;
        manifest.membership_files = read(&directory, memberships, &mut size)?;
        manifest.review_segment_contributions =
            read::<(String, Vec<String>)>(&directory, contributions, &mut size)?
                .into_iter()
                .collect();
        manifest.format_version = MANIFEST_FORMAT_VERSION;
    }
    Ok((manifest, size))
}

/// A report needs neither the raw filenames nor the publisher's map from
/// raw segments to contribution fragments. Hold the page-sweep guard only
/// for a paged reader, and decode the two raw lists on first detail access.
#[derive(Debug)]
pub(crate) struct RawPages {
    _guard: fs::File,
    segments: Vec<String>,
    memberships: Vec<String>,
    loaded: std::sync::OnceLock<(Vec<String>, Vec<String>)>,
}

impl RawPages {
    pub(crate) fn open(
        root: &Path,
    ) -> Result<(
        crate::reclamation::SnapshotPin,
        crate::metadata_cache::Parsed<UsageManifest>,
        Option<Self>,
    )> {
        let guard = storage_file::open_read_write(&root.join(".manifest-pages.lock"))?;
        crate::read_cancel::lock_shared(&guard)?;
        let mut pages = None;
        let (pin, parsed) = crate::reclamation::SnapshotPin::load_using(root, |store| {
            pages = None;
            // Only the header is read. Cache its complete identity together
            // with the page list, never a partial manifest in the full cache.
            static CACHE: crate::metadata_cache::JsonCache<(
                std::sync::Arc<UsageManifest>,
                Option<Index>,
            )> = crate::metadata_cache::JsonCache::new();
            let header = match CACHE.load_with(store.path(), |bytes| {
                let mut manifest: UsageManifest = serde_json::from_slice(bytes)?;
                let index = if manifest.format_version == PAGED_MANIFEST {
                    manifest.format_version = MANIFEST_FORMAT_VERSION;
                    Some(serde_json::from_slice::<Index>(bytes)?)
                } else {
                    None
                };
                Ok(((std::sync::Arc::new(manifest), index), bytes.len()))
            }) {
                Err(crate::StorageError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                    return store.load_shared();
                }
                result => result?,
            };
            if let Some(index) = &header.value.1 {
                let [segments, memberships, _] = index.metadata_pages.as_slice() else {
                    return Err(invalid("invalid manifest page index"));
                };
                pages = Some((segments.clone(), memberships.clone()));
            }
            Ok(crate::metadata_cache::Parsed {
                value: std::sync::Arc::clone(&header.value.0),
                revision: header.revision,
                identity: header.identity,
            })
        })?;
        Ok((
            pin,
            parsed,
            pages.map(|(segments, memberships)| Self {
                _guard: guard,
                segments,
                memberships,
                loaded: std::sync::OnceLock::new(),
            }),
        ))
    }

    pub(crate) fn files(&self, root: &Path) -> Result<(&[String], &[String])> {
        if self.loaded.get().is_none() {
            let directory = root.join(MANIFEST_PAGES);
            let mut size = 0;
            let segments = read(&directory, &self.segments, &mut size)?;
            let memberships = read(&directory, &self.memberships, &mut size)?;
            let _ = self.loaded.set((segments, memberships));
        }
        let (segments, memberships) = self
            .loaded
            .get()
            .ok_or_else(|| invalid("missing initialized usage pages"))?;
        Ok((segments, memberships))
    }
}
