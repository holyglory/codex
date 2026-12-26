//! A client activation signal, consumed into the existing event bridge.
//! This directory contains no clocks, review state, or completion receipts.
use super::*;
use codex_file_watcher::FileWatcher;
use codex_file_watcher::FileWatcherSubscriber;
use codex_file_watcher::WatchPath;
use codex_file_watcher::WatchRegistration;
use codex_protocol::ThreadId;
use codex_utils_absolute_path::AbsolutePathBuf;
use tokio::io::AsyncReadExt;

pub(super) struct Activation {
    home: AbsolutePathBuf,
    directory: AbsolutePathBuf,
    receiver: codex_file_watcher::Receiver,
    _subscriber: FileWatcherSubscriber,
    _registration: WatchRegistration,
}
impl Activation {
    pub(super) fn new(home: &AbsolutePathBuf, watcher: &Arc<FileWatcher>) -> Option<Self> {
        let directory = home.join(codex_core::COORDINATOR_ALARM_ACTIVATION_DIRECTORY);
        let (subscriber, receiver) = watcher.add_subscriber();
        let registration = subscriber.register_paths(vec![WatchPath {
            path: directory.to_path_buf(),
            recursive: true,
        }]);
        registration.registration_succeeded().then_some(Self {
            home: home.clone(),
            directory,
            receiver,
            _subscriber: subscriber,
            _registration: registration,
        })
    }
    pub(super) async fn changed(&mut self) {
        let _ = self.receiver.recv().await;
    }
    pub(super) async fn pending(&self) -> Result<Vec<ThreadId>, SourceError> {
        let mut entries = match tokio::fs::read_dir(self.directory.as_path()).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(_) => return Err(SourceError::Unavailable),
        };
        let mut pending = Vec::new();
        for _ in 0..codex_event_subscriptions::MAX_TOTAL_SUBSCRIPTIONS {
            let Some(entry) = entries
                .next_entry()
                .await
                .map_err(|_| SourceError::Unavailable)?
            else {
                break;
            };
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Ok(thread) = ThreadId::from_string(&name) else {
                continue;
            };
            if name != thread.to_string()
                || !entry
                    .file_type()
                    .await
                    .map_err(|_| SourceError::Unavailable)?
                    .is_file()
            {
                continue;
            }
            let file = match tokio::fs::File::open(entry.path()).await {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return Err(SourceError::Unavailable),
            };
            let mut bytes = Vec::new();
            file.take(64)
                .read_to_end(&mut bytes)
                .await
                .map_err(|_| SourceError::Unavailable)?;
            if bytes == b"codex.alarm-route.v1\n" && self.has_work_binding(thread).await? {
                pending.push(thread);
            }
        }
        Ok(pending)
    }

    async fn has_work_binding(&self, thread: ThreadId) -> Result<bool, SourceError> {
        let home = self.home.clone();
        let binding = tokio::task::spawn_blocking(move || {
            codex_usage::read_current_work_binding(home.as_path(), &thread.to_string())
        })
        .await
        .map_err(|_| SourceError::Unavailable)?
        .map_err(|_| SourceError::Unavailable)?;
        Ok(binding
            .and_then(|binding| binding.update.native_project_id)
            .is_some())
    }

    pub(super) async fn acknowledge(
        &self,
        store: &SqliteEventSubscriptionStore,
        requests: Vec<ThreadId>,
    ) -> Result<(), SourceError> {
        for thread in requests {
            // The caller can clear its work binding while the Coordinator is offline.
            // Only acknowledge the marker if this thread is still enrolled.
            if !self.has_work_binding(thread).await? {
                continue;
            }
            store
                .ensure_event_route(
                    thread,
                    codex_core::coordinator_review_route_filter(thread),
                    chrono::Utc::now().timestamp_millis(),
                )
                .await
                .map_err(|_| SourceError::Unavailable)?;
            match tokio::fs::remove_file(self.directory.join(thread.to_string())).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(SourceError::Unavailable),
            }
        }
        Ok(())
    }
}
