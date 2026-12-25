use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io;
use std::io::Read;
use std::io::Write;
use std::path::Path;

use codex_account_registry::AccountId;
use codex_protocol::ThreadId;
use codex_protocol::error::CodexErr;
use codex_protocol::error::Result;

use super::Session;
use crate::config::Config;

// Account routing follows the local thread identity and is independent of creator ownership.
struct ThreadAccountAssignment(AccountId);

const ASSIGNMENT_DIRECTORY: &str = "thread-account-assignments";

/// Enumerate persisted, valid chat assignments. Active and ephemeral turns are reported separately.
pub fn assigned_account_threads(home: &Path) -> io::Result<HashMap<AccountId, Vec<ThreadId>>> {
    let directory = home.join(ASSIGNMENT_DIRECTORY);
    let mut assignments: HashMap<AccountId, Vec<ThreadId>> = HashMap::new();
    match directory.symlink_metadata() {
        Ok(metadata) if !metadata.is_dir() => return Ok(assignments),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(assignments),
        Err(error) => return Err(error),
        Ok(_) => {}
    }
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Ok(thread_id) = ThreadId::from_string(name) else {
            continue;
        };
        if thread_id.to_string() != name || !entry.file_type()?.is_file() {
            continue;
        }
        match read_assignment(&entry.path()) {
            Ok(Some(account)) => assignments.entry(account).or_default().push(thread_id),
            Ok(None) => {}
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {}
            Err(error) => return Err(error),
        }
    }
    for ids in assignments.values_mut() {
        ids.sort_unstable_by_key(ToString::to_string);
    }
    Ok(assignments)
}

impl Session {
    pub(super) async fn thread_account_assignment(
        &self,
        config: &Config,
    ) -> Result<Option<AccountId>> {
        if config.ephemeral {
            return Ok(self
                .services
                .thread_extension_data
                .get::<ThreadAccountAssignment>()
                .map(|assignment| assignment.0.clone()));
        }
        let path = config
            .codex_home
            .join(ASSIGNMENT_DIRECTORY)
            .join(self.thread_id().to_string())
            .into_path_buf();
        tokio::task::spawn_blocking(move || read_assignment(&path))
            .await
            .map_err(io::Error::other)
            .and_then(std::convert::identity)
            .map_err(assignment_error)
    }

    pub(super) async fn save_thread_account_assignment(
        &self,
        config: &Config,
        previous: Option<&AccountId>,
        account_id: &AccountId,
    ) -> Result<()> {
        if config.ephemeral {
            self.services
                .thread_extension_data
                .insert(ThreadAccountAssignment(account_id.clone()));
            return Ok(());
        }
        let directory = config.codex_home.join(ASSIGNMENT_DIRECTORY).into_path_buf();
        let path = directory.join(self.thread_id().to_string());
        let previous = previous.cloned();
        let account_id = account_id.clone();
        tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&directory)?;
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(directory.join(".lock"))?;
            lock.lock()?;
            let current = read_assignment(&path)?;
            if current.as_ref() == Some(&account_id) {
                return Ok(());
            }
            if current != previous {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "the chat account assignment changed while selecting an account",
                ));
            }
            let mut file = tempfile::NamedTempFile::new_in(&directory)?;
            file.write_all(account_id.as_str().as_bytes())?;
            file.as_file().sync_all()?;
            file.persist(path).map_err(|error| error.error)?;
            Ok(())
        })
        .await
        .map_err(io::Error::other)
        .and_then(std::convert::identity)
        .map_err(assignment_error)
    }
}

fn read_assignment(path: &Path) -> io::Result<Option<AccountId>> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut value = String::new();
    file.take(/*limit*/ 64).read_to_string(&mut value)?;
    value
        .parse()
        .map(Some)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn assignment_error(error: io::Error) -> CodexErr {
    tracing::warn!(%error, "chat account assignment unavailable");
    CodexErr::Fatal("chat account assignment is unavailable. Retry the turn.".to_string())
}
