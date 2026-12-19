//! Private per-user usage storage, using the repository's shared protection API.
//! Only owned usage directories are protected; CODEX_HOME and generic ancestors
//! retain their existing permissions. Payloads are written only after protection.
use std::fs;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::Component;
use std::path::Path;

use codex_private_storage::PrivateStorageError;
use codex_private_storage::ensure_private_directory;
use codex_private_storage::ensure_private_file;

use crate::Result;
use crate::StorageError;
use crate::USAGE_DIRECTORY_NAME;

#[cfg(unix)]
const PRIVATE_FILE_MODE: u32 = 0o600;

// Dedicated Linux replay tests also read from worker threads. Keep their
// live source read-only across those opens, including permission checks.
#[cfg(all(test, target_os = "linux"))]
static REPLAY_SOURCE: std::sync::Mutex<Option<std::path::PathBuf>> = std::sync::Mutex::new(None);

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn read_only_replay(home: &Path) -> Result<impl Drop> {
    struct Scope;
    impl Drop for Scope {
        fn drop(&mut self) {
            *REPLAY_SOURCE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        }
    }
    let root = home.join(USAGE_DIRECTORY_NAME);
    codex_private_storage::verify_private_directory(&root).map_err(private_error)?;
    let mut source = REPLAY_SOURCE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if source.is_some() {
        return Err(io::Error::other("usage replay already active").into());
    }
    *source = Some(root);
    Ok(Scope)
}

#[cfg(all(test, target_os = "linux"))]
fn read_only(path: &Path) -> bool {
    REPLAY_SOURCE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .as_ref()
        .is_some_and(|root| path.starts_with(root))
}

pub(crate) fn ensure_usage_directory(root: &Path) -> Result<()> {
    #[cfg(all(test, target_os = "linux"))]
    if read_only(root) {
        return Err(io::Error::other("read-only usage replay").into());
    }
    protect_directory(root)?;
    protect_directory(&root.join("segments"))
}

pub(crate) fn open_append(path: &Path) -> Result<File> {
    open_private(
        path,
        OpenOptions::new().create(true).read(true).append(true),
    )
}

pub(crate) fn open_read_write(path: &Path) -> Result<File> {
    #[cfg(all(test, target_os = "linux"))]
    if read_only(path) {
        protect_existing(path)?;
        return Ok(File::open(path)?);
    }
    open_private(
        path,
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true),
    )
}

pub(crate) fn create_new(path: &Path) -> Result<File> {
    open_private(path, OpenOptions::new().create_new(true).write(true))
}

fn open_private(path: &Path, options: &mut OpenOptions) -> Result<File> {
    prepare_parent(path)?;
    #[cfg(unix)]
    options.mode(PRIVATE_FILE_MODE);
    let file = options.open(path)?;
    protect_file(path)?;
    Ok(file)
}

pub(crate) fn protect_existing(path: &Path) -> Result<()> {
    #[cfg(all(test, target_os = "linux"))]
    if read_only(path) {
        codex_private_storage::verify_private_file(path).map_err(private_error)?;
        if let Some(parent) = path.parent() {
            codex_private_storage::verify_private_directory(parent).map_err(private_error)?;
        }
        return Ok(());
    }
    protect_file(path)?;
    protect_owned_parent(path)
}

// Even an unchanged chmod updates ctime and can wait on a filesystem journal
// transaction. Keep the shared type and permission checks on every open. Only
// skip repair for our own entries with no special bits, never for a symlink.
#[cfg(unix)]
fn has_private_mode(path: &Path, required: u32) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| {
        !metadata.is_symlink()
            && metadata.mode() & 0o7777 == required
            // SAFETY: geteuid has no arguments or preconditions.
            && metadata.uid() == unsafe { libc::geteuid() }
    })
}

fn protect_file(path: &Path) -> Result<()> {
    #[cfg(unix)]
    if has_private_mode(path, PRIVATE_FILE_MODE) {
        return codex_private_storage::verify_private_file(path).map_err(private_error);
    }
    ensure_private_file(path).map_err(private_error)
}

fn protect_directory(path: &Path) -> Result<()> {
    #[cfg(unix)]
    if has_private_mode(path, /*required*/ 0o700) {
        return codex_private_storage::verify_private_directory(path).map_err(private_error);
    }
    ensure_private_directory(path).map_err(private_error)
}

/// DuckDB creates files inside an already-private directory. Protect and verify
/// its completed output before making any manifest reference visible.
pub(crate) fn finish_generated(path: &Path) -> Result<()> {
    protect_existing(path)?;
    OpenOptions::new().write(true).open(path)?.sync_all()?;
    Ok(())
}

fn prepare_parent(path: &Path) -> Result<()> {
    #[cfg(all(test, target_os = "linux"))]
    if read_only(path) {
        return Err(io::Error::other("read-only usage replay").into());
    }
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        && (!cfg!(unix) || !parent.is_dir())
    {
        fs::create_dir_all(parent)?;
    }
    protect_owned_parent(path)
}

fn protect_owned_parent(path: &Path) -> Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    let Some(root) = parent.ancestors().find(|path| {
        path.file_name()
            .is_some_and(|name| name == USAGE_DIRECTORY_NAME)
    }) else {
        return Ok(());
    };
    // A generic relative path must not redirect directory protection outside
    // the owned namespace. Its file still receives private permissions.
    let suffix = parent
        .strip_prefix(root)
        .map_err(|_| StorageError::InvalidData("invalid usage parent".into()))?;
    if suffix
        .components()
        .any(|component| component == Component::ParentDir)
    {
        return Ok(());
    }
    protect_directory(root)?;
    if parent != root {
        protect_directory(parent)?;
    }
    Ok(())
}

fn private_error(error: PrivateStorageError) -> StorageError {
    match error {
        PrivateStorageError::Io { source, .. } => StorageError::Io(source),
        error => StorageError::Io(io::Error::other(error)),
    }
}
