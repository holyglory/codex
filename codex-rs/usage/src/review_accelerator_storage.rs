//! A source list is also a per-run reader pin and a durable cleanup marker.
//! Write it *before* opening the output. A killed writer leaves at most one
//! partial output, discoverable without scanning the canonical segments.
use std::collections::HashSet;
use std::fs;
use std::fs::File;
use std::fs::TryLockError;
use std::io;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::time::SystemTime;

use serde::Deserialize;
use serde::Serialize;

use super::Index;
use super::Pin;
use super::observations;
use super::pins;
use super::prefix;
use crate::Result;
use crate::TimeRange;
use crate::projection_storage::check_reserve;
use crate::review_state::invalid;
use crate::storage_file;

const INDEX: &str = "clustered-review.json";
const PENDING: &str = ".clustered-review.tmp";
const MARKERS: &str = "clustered-review";
const PREFIX: &str = "clustered-review-";
const MAX_METADATA: u64 = 8 << 20;
pub(super) const MAX_OUTPUT: u64 = 128 << 20;
const DISK_BUDGET: u64 = 4 << 30;

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
struct Stamp {
    bytes: u64,
    modified_ns: u128,
    #[cfg(unix)]
    inode: u64,
}

impl Stamp {
    fn read(path: &Path) -> Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        let metadata = regular(path)?;
        Ok(Self {
            bytes: metadata.len(),
            modified_ns: metadata
                .modified()?
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_err(|_| invalid("invalid clustered review timestamp"))?
                .as_nanos(),
            #[cfg(unix)]
            inode: metadata.ino(),
        })
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Run {
    pub(super) file: String,
    pub(super) rows: u64,
    pub(super) first: i64,
    pub(super) last: i64,
    pub(super) source_count: usize,
    data: Stamp,
    proof: Stamp,
    sources_hash: String,
}

impl Run {
    pub(super) fn data_bytes(&self) -> u64 {
        self.data.bytes
    }

    pub(super) fn marker_bytes(&self) -> u64 {
        self.proof.bytes
    }

    pub(super) fn charge(&self, remaining: u64) -> Option<u64> {
        remaining
            .checked_sub(self.data.bytes)?
            .checked_sub(self.proof.bytes)
    }

    pub(super) fn overlaps(&self, range: TimeRange) -> bool {
        self.first < range.end_ms() && self.last >= range.start_ms()
    }

    pub(super) fn pin(&self, root: &Path) -> Option<File> {
        let marker = root.join(MARKERS).join(&self.file);
        if Stamp::read(&marker).ok()? != self.proof {
            return None;
        }
        let pin = File::open(marker).ok()?;
        pin.try_lock_shared().ok()?;
        (Stamp::read(&root.join("segments").join(&self.file)).ok()? == self.data).then_some(pin)
    }

    /// Validate through this request's fresh, locked handle. Share the
    /// lock only after reading so concurrent requests never share offsets.
    pub(super) fn pin_sources(&self, root: &Path) -> Option<(Pin, Vec<String>)> {
        let pin = self.pin(root)?;
        let sources = self.read_sources(&pin).ok()?;
        Some((pins::share(pin)?, sources))
    }

    pub(super) fn sources(&self, root: &Path) -> Result<Vec<String>> {
        self.read_sources(&File::open(root.join(MARKERS).join(&self.file))?)
    }

    fn read_sources(&self, file: &File) -> Result<Vec<String>> {
        // The committed marker size is bounded by MAX_METADATA. Detect
        // growth without reading more than a single extra byte.
        let limit = self.proof.bytes + 1;
        let mut bytes = Vec::with_capacity(limit as usize);
        file.take(limit).read_to_end(&mut bytes)?;
        if bytes.len() as u64 != self.proof.bytes
            || blake3::hash(&bytes).to_hex().as_str() != self.sources_hash
        {
            return Err(invalid("invalid clustered review source list"));
        }
        let sources: Vec<String> = serde_json::from_slice(&bytes)?;
        if sources.len() != self.source_count || sources.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(invalid("unordered clustered review sources"));
        }
        Ok(sources)
    }
}

/// Apply source claims in index order even if reads finish out of order.
/// Only one pass per process may queue decoded lists, and only for a
/// bounded set of small inputs. Contending passes keep streaming.
pub(super) fn read_source_markers(
    root: &Path,
    runs: &[Run],
    mut accept: impl FnMut(&Run, Pin, Vec<String>),
) -> Result<()> {
    static BATCH: std::sync::Mutex<()> = std::sync::Mutex::new(());
    if (3..=super::MAX_PARQUET_FILES).contains(&runs.len())
        && runs.iter().map(Run::marker_bytes).sum::<u64>() <= 1 << 20
        && let Ok(_batch) = BATCH.try_lock()
    {
        return super::blocks::read_markers(
            runs,
            |run| Ok((run, run.pin_sources(root))),
            |(run, entry)| {
                if let Some((pin, names)) = entry {
                    accept(run, pin, names);
                }
                Ok(())
            },
        );
    }
    for run in runs {
        crate::read_cancel::check()?;
        if let Some((pin, names)) = run.pin_sources(root) {
            accept(run, pin, names);
        }
    }
    crate::read_cancel::check()
}

pub(super) fn regular(path: &Path) -> io::Result<fs::Metadata> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() {
        return Err(io::Error::other("expected regular review file"));
    }
    Ok(metadata)
}

fn exists(path: &Path) -> io::Result<bool> {
    match regular(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

#[derive(Clone, Copy)]
pub(super) enum Contents {
    Parquet,
    IdFilter,
    Blocks,
    ChatPrefix,
}

impl Contents {
    fn suffix(self) -> &'static str {
        match self {
            Self::Parquet => ".parquet",
            Self::IdFilter => ".ids",
            Self::Blocks => ".blocks",
            Self::ChatPrefix => ".chat",
        }
    }

    fn accepts(self, name: &str) -> bool {
        name.strip_prefix(PREFIX)
            .and_then(|id| id.strip_suffix(self.suffix()))
            .is_some_and(|id| id.len() == 64 && id.bytes().all(|byte| byte.is_ascii_hexdigit()))
    }
}

pub(crate) fn valid_name(name: &str) -> bool {
    Contents::Parquet.accepts(name)
}

pub(super) fn digest(value: &impl Serialize) -> Result<String> {
    Ok(blake3::hash(&serde_json::to_vec(value)?)
        .to_hex()
        .to_string())
}

/// Bind every run to the typed schema and the actual pricing query, including
/// rates, validity windows, source hashes and rounding. An old index falls
/// back to canonical sources until rebuilt. Page commitments are unchanged.
fn index_digest(index: &Index) -> Result<String> {
    digest(&(
        "prepriced-measurements-v4",
        crate::report_query::sql_columns(crate::review_storage::OPERATION_COLUMNS),
        crate::report_query::sql_columns(crate::review_storage::CONTRIBUTION_COLUMNS),
        crate::report_metrics::clustered_measurements("SELECT * FROM captured"),
        index,
    ))
}

pub(super) fn check_directories(root: &Path) -> Option<()> {
    for directory in [root.to_owned(), root.join(MARKERS), root.join("segments")] {
        if !fs::symlink_metadata(directory).ok()?.is_dir() {
            return None;
        }
    }
    Some(())
}

pub(super) fn load(root: &Path) -> Option<Index> {
    check_directories(root)?;
    let path = root.join(INDEX);
    if regular(&path).ok()?.len() > MAX_METADATA {
        return None;
    }
    let (checksum, mut index): (String, Index) =
        serde_json::from_slice(&fs::read(path).ok()?).ok()?;
    let mut files = HashSet::new();
    let mut used = 0;
    let mut valid = |contents: Contents, run: &Run| {
        if !contents.accepts(&run.file)
            || !files.insert(run.file.clone())
            || !(1..=MAX_OUTPUT).contains(&run.data.bytes)
            || !(1..=MAX_METADATA).contains(&run.proof.bytes)
            || run.first > run.last
        {
            return false;
        }
        used += run.data.bytes + run.proof.bytes;
        true
    };
    if index_digest(&index).ok()? != checksum
        || !index
            .operations
            .iter()
            .chain(&index.contributions)
            .map(|run| (Contents::Parquet, run))
            .chain(
                index
                    .proof
                    .iter()
                    .flat_map(|proof| &proof.parts)
                    .chain(&index.operation_proofs)
                    .map(|proof| (Contents::IdFilter, &proof.filter)),
            )
            .all(|(contents, run)| valid(contents, run) && run.rows > 0 && run.source_count > 0)
    {
        return None;
    }
    // A run containing only lifecycle facts has a valid empty supplement.
    // Reject malformed optional metadata independently of the original runs.
    index
        .measurements
        .retain(|_, run| valid(Contents::Parquet, run) && run.source_count == 1);
    index
        .timelines
        .retain(|_, run| valid(Contents::Parquet, run) && run.source_count == 1 && run.rows > 0);
    index
        .blocks
        .retain(|_, run| valid(Contents::Blocks, run) && run.source_count == 1);
    let mut chat_bytes = 0;
    index.chat_prefixes.retain(|_, entry| {
        let run = &entry.run;
        if run.data.bytes > prefix::MAX_BYTES || !valid(Contents::ChatPrefix, run) {
            return false;
        }
        chat_bytes += run.data.bytes + run.proof.bytes;
        true
    });
    if index.chat_prefixes.len() > prefix::MAX_CHATS || chat_bytes > prefix::BUDGET {
        index.chat_prefixes.clear();
    }
    if !observations::fits_budget(&index.observation_times) {
        index.observation_times.clear();
    }
    index
        .observation_times
        .retain(|_, run| run.source_count == 1 && valid(Contents::Blocks, run));
    if used > DISK_BUDGET {
        index.observation_times.clear();
        index.chat_prefixes.clear();
        index.blocks.clear();
        index.timelines.clear();
        index.measurements.clear();
    }
    Some(index)
}

impl Index {
    pub(super) fn runs(&self) -> impl Iterator<Item = &Run> {
        self.operations
            .iter()
            .chain(&self.contributions)
            .chain(self.measurements.values())
            .chain(self.timelines.values())
            .chain(self.blocks.values())
            .chain(self.chat_prefixes.values().map(|entry| &entry.run))
            .chain(
                self.proof
                    .iter()
                    .flat_map(|proof| &proof.parts)
                    .chain(&self.operation_proofs)
                    .map(|proof| &proof.filter),
            )
    }
}

pub(super) struct Writer<'a> {
    pub(super) root: &'a Path,
    _lock: File,
    used: u64,
    chat_bytes: u64,
}

impl<'a> Writer<'a> {
    pub(super) fn acquire(root: &'a Path) -> Result<Option<Self>> {
        for directory in [root.to_owned(), root.join("segments"), root.join(MARKERS)] {
            match fs::symlink_metadata(&directory) {
                Ok(metadata) if !metadata.is_dir() => {
                    return Err(invalid("invalid clustered review directory"));
                }
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
                _ => {}
            }
        }
        storage_file::ensure_usage_directory(root)?;
        let path = root.join(MARKERS).join(".writer.lock");
        exists(&path)?;
        let lock = storage_file::open_read_write(&path)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(error)) => return Err(error.into()),
        }
        if exists(&root.join(PENDING))? {
            fs::remove_file(root.join(PENDING))?;
        }
        exists(&root.join(INDEX))?;
        Ok(Some(Self {
            root,
            _lock: lock,
            used: 0,
            chat_bytes: 0,
        }))
    }

    pub(super) fn sweep(&mut self, index: &Index) -> Result<()> {
        let live = index
            .runs()
            // Optional time blocks are pinned only during a clipped count.
            // A lease can still fall back to its pinned primary files.
            .chain(index.observation_times.values())
            .map(|run| run.file.as_str())
            .collect::<HashSet<_>>();
        let mut used = 0u64;
        let mut chat_bytes = 0u64;
        for entry in fs::read_dir(self.root.join(MARKERS))? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str().filter(|name| {
                valid_name(name)
                    || Contents::IdFilter.accepts(name)
                    || Contents::Blocks.accepts(name)
                    || Contents::ChatPrefix.accepts(name)
            }) else {
                continue;
            };
            if !entry.file_type()?.is_file() {
                continue;
            }
            let marker = entry.path();
            let size = entry.metadata()?.len();
            let data = self.root.join("segments").join(name);
            let bytes = match fs::symlink_metadata(&data) {
                Ok(metadata) if metadata.is_file() => Some(metadata.len()),
                Ok(_) => continue,
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            if !live.contains(name)
                && let Ok(file) = fs::OpenOptions::new().read(true).write(true).open(&marker)
                && file.try_lock().is_ok()
            {
                if bytes.is_some() {
                    fs::remove_file(data)?;
                }
                drop(file);
                fs::remove_file(marker)?;
                continue;
            }
            let charged = size.saturating_add(bytes.unwrap_or_default());
            used = used.saturating_add(charged);
            if Contents::ChatPrefix.accepts(name) {
                chat_bytes = chat_bytes.saturating_add(charged);
            }
        }
        self.used = used;
        self.chat_bytes = chat_bytes;
        Ok(())
    }

    pub(super) fn full(&self) -> bool {
        !self.can_stage(/*files*/ 1)
    }

    // Reserve all parts before a large ID scan. The shared budget includes
    // the still published generation and obsolete outputs held by readers.
    pub(super) fn can_stage(&self, files: u64) -> bool {
        files <= DISK_BUDGET.saturating_sub(self.used) / (MAX_OUTPUT + MAX_METADATA)
    }

    /// Reserve room for the next primary output. Include source markers
    /// and obsolete prefixes still pinned by an older reader in both caps.
    pub(super) fn write_chat_prefix(
        &mut self,
        sources: &mut [String],
        payload: &[u8],
    ) -> Result<Option<Run>> {
        let bytes = payload.len() as u64;
        let charge = bytes.saturating_add(serde_json::to_vec(sources)?.len() as u64);
        if !(1..=prefix::MAX_BYTES).contains(&bytes)
            || self.chat_bytes.saturating_add(charge) > prefix::BUDGET
            || self.used.saturating_add(charge) > DISK_BUDGET - MAX_OUTPUT - MAX_METADATA
        {
            return Ok(None);
        }
        let run = self.write_run(
            Contents::ChatPrefix,
            sources,
            /*rows*/ 1,
            i64::MIN,
            i64::MAX,
            |path| {
                storage_file::create_new(path)?.write_all(payload)?;
                Ok(())
            },
        )?;
        self.chat_bytes += run.data.bytes + run.proof.bytes;
        Ok(Some(run))
    }

    pub(super) fn write_run(
        &mut self,
        contents: Contents,
        sources: &mut [String],
        rows: u64,
        first: i64,
        last: i64,
        generate: impl FnOnce(&Path) -> Result<()>,
    ) -> Result<Run> {
        sources.sort_unstable();
        let bytes = serde_json::to_vec(sources)?;
        if bytes.len() as u64 > MAX_METADATA || self.full() {
            return Err(invalid("clustered review exceeds disk budget"));
        }
        check_reserve(self.root, MAX_OUTPUT + MAX_METADATA)?;
        let sources_hash = blake3::hash(&bytes).to_hex().to_string();
        let id = digest(&(&sources_hash, std::process::id(), SystemTime::now()))?;
        let file = format!("{PREFIX}{id}{}", contents.suffix());
        let marker = self.root.join(MARKERS).join(&file);
        let path = self.root.join("segments").join(&file);
        if exists(&path)? {
            return Err(invalid("clustered review output already exists"));
        }
        let mut output = storage_file::create_new(&marker)?;
        // An optional build can fail and leave a partial output. Keep its
        // entire reservation charged until the next authoritative sweep.
        self.used += MAX_OUTPUT + MAX_METADATA;
        output.write_all(&bytes)?;
        output.sync_all()?;
        drop(output);
        #[cfg(unix)]
        File::open(self.root.join(MARKERS))?.sync_all()?;
        generate(&path)?;
        storage_file::finish_generated(&path)?;
        let data = Stamp::read(&path)?;
        if !(1..=MAX_OUTPUT).contains(&data.bytes) {
            return Err(invalid("invalid clustered review output size"));
        }
        let proof = Stamp::read(&marker)?;
        self.used -= MAX_OUTPUT + MAX_METADATA;
        self.used += data.bytes + proof.bytes;
        Ok(Run {
            file,
            rows,
            first,
            last,
            source_count: sources.len(),
            data,
            proof,
            sources_hash,
        })
    }

    pub(super) fn publish(&self, index: &mut Index) -> Result<()> {
        let mut bytes = serde_json::to_vec(&(index_digest(index)?, &*index))?;
        // Optional exclusions must not crowd out data needed for complete
        // reports. Keep the attempt marker to avoid repeated idle probes.
        if bytes.len() as u64 > MAX_METADATA {
            for entry in index.chat_prefixes.values_mut() {
                if let Some(checks) = &mut entry.alias_checks {
                    checks.clear();
                }
            }
            bytes = serde_json::to_vec(&(index_digest(index)?, &*index))?;
        }
        if bytes.len() as u64 > MAX_METADATA && !index.observation_times.is_empty() {
            index.observation_times.clear();
            bytes = serde_json::to_vec(&(index_digest(index)?, &*index))?;
        }
        if bytes.len() as u64 > MAX_METADATA && !index.chat_prefixes.is_empty() {
            index.chat_prefixes.clear();
            bytes = serde_json::to_vec(&(index_digest(index)?, &*index))?;
        }
        // Drop the outermost cache first. Blocks cannot be used without the
        // typed runs they reference and must not crowd them out of the index.
        if bytes.len() as u64 > MAX_METADATA && !index.blocks.is_empty() {
            index.blocks.clear();
            bytes = serde_json::to_vec(&(index_digest(index)?, &*index))?;
        }
        if bytes.len() as u64 > MAX_METADATA && !index.timelines.is_empty() {
            index.timelines.clear();
            bytes = serde_json::to_vec(&(index_digest(index)?, &*index))?;
        }
        if bytes.len() as u64 > MAX_METADATA && !index.measurements.is_empty() {
            index.measurements.clear();
            bytes = serde_json::to_vec(&(index_digest(index)?, &*index))?;
        }
        if bytes.len() as u64 > MAX_METADATA {
            return Err(invalid("oversized clustered review metadata"));
        }
        check_reserve(self.root, bytes.len() as u64)?;
        let path = self.root.join(PENDING);
        let mut output = storage_file::create_new(&path)?;
        output.write_all(&bytes)?;
        output.sync_all()?;
        drop(output);
        #[cfg(unix)]
        File::open(self.root.join("segments"))?.sync_all()?;
        fs::rename(path, self.root.join(INDEX))?;
        #[cfg(unix)]
        File::open(self.root)?.sync_all()?;
        Ok(())
    }
}
