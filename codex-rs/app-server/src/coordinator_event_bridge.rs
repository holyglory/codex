//! Delivers Coordinator-owned review reminders through the generic thread alarm store.
#[path = "coordinator_activation.rs"]
mod activation;
#[path = "coordinator_alarm.rs"]
mod alarm;
#[path = "coordinator_reminder_source.rs"]
mod source;

use chrono::DateTime;
use codex_event_subscriptions::EventSubscriptionService;
use codex_event_subscriptions::PublishedEvent;
use codex_event_subscriptions::SourceCursor;
use codex_event_subscriptions::Subscription;
use codex_state::SqliteEventSubscriptionStore;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::JoinError;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const REVIEW_NAMESPACE: &str = "codex.review.v1";
const RETRY_INITIAL: Duration = Duration::from_millis(100);
const RETRY_MAX: Duration = Duration::from_secs(60);

#[derive(Debug, PartialEq, Eq)]
enum SourceError {
    Cancelled,
    Unavailable,
    InvalidEnvelope,
    CursorStale,
}

pub(crate) struct CoordinatorEventBridge {
    store: Arc<SqliteEventSubscriptionStore>,
    cancellation: CancellationToken,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl CoordinatorEventBridge {
    pub(crate) fn spawn(
        store: Arc<SqliteEventSubscriptionStore>,
        service: Arc<EventSubscriptionService>,
        home: codex_utils_absolute_path::AbsolutePathBuf,
        file_watcher: Arc<codex_file_watcher::FileWatcher>,
    ) -> Self {
        let installed = std::env::var_os("PATH").is_some_and(|path| {
            std::env::split_paths(&path).any(|directory| {
                directory
                    .join(format!("devcoordinator2{}", std::env::consts::EXE_SUFFIX))
                    .is_file()
            })
        });
        let activation = (installed && file_watcher.is_live())
            .then(|| activation::Activation::new(&home, &file_watcher))
            .flatten();
        store.set_alarm_delivery_capable(activation.is_some());
        let cancellation = CancellationToken::new();
        let task = tokio::spawn({
            let store = Arc::clone(&store);
            let cancellation = cancellation.clone();
            async move {
                if let Some(activation) = activation {
                    run_bridge(store, service, cancellation, activation).await;
                }
            }
        });
        Self {
            store,
            cancellation,
            task: Mutex::new(Some(task)),
        }
    }

    pub(crate) fn cancel(&self) {
        self.store.set_alarm_delivery_capable(false);
        self.cancellation.cancel();
    }

    pub(crate) async fn shutdown(&self) -> Result<(), JoinError> {
        self.cancel();
        let task = self.task.lock().await.take();
        if let Some(task) = task {
            tokio_util::task::AbortOnDropHandle::new(task).await?;
        }
        Ok(())
    }
}

impl Drop for CoordinatorEventBridge {
    fn drop(&mut self) {
        self.cancel();
        if let Some(task) = self.task.get_mut().take() {
            task.abort();
        }
    }
}

async fn run_bridge(
    store: Arc<SqliteEventSubscriptionStore>,
    service: Arc<EventSubscriptionService>,
    cancellation: CancellationToken,
    mut activation: activation::Activation,
) {
    let mut recipients = BTreeSet::new();
    let mut cursor = None;
    let mut retry = RETRY_INITIAL;
    let mut last_error = None;
    let mut probe_requested = false;
    loop {
        let mut checking_source = false;
        let result = async {
            probe_requested |= store.take_alarm_delivery_probe_request();
            let mut routes = store
                .coordinator_subscriptions()
                .await
                .map_err(|_| SourceError::Unavailable)?;
            let requests = activation.pending().await?;
            if routes.is_empty() && !probe_requested && requests.is_empty() {
                tokio::select! {
                    _ = cancellation.cancelled() => return Err(SourceError::Cancelled),
                    _ = activation.changed() => return Ok(()),
                    _ = store.await_source_change() => return Ok(()),
                }
            }
            checking_source = true;
            let snapshot = if store.alarm_delivery_available() && requests.is_empty() {
                None
            } else {
                Some(source::pending(&cancellation).await?)
            };
            if !requests.is_empty() {
                activation.acknowledge(&store, requests).await?;
                routes = store
                    .coordinator_subscriptions()
                    .await
                    .map_err(|_| SourceError::Unavailable)?;
            }
            store.set_alarm_delivery_available(true);
            probe_requested = false;
            let current: BTreeSet<_> = routes.iter().map(|route| route.id).collect();
            if current != recipients {
                // A newly attached thread may already have a due reminder.
                cursor = None;
                recipients = current;
            }
            if routes.is_empty() {
                tokio::select! {
                    _ = cancellation.cancelled() => return Err(SourceError::Cancelled),
                    _ = activation.changed() => return Ok(()),
                    _ = store.await_source_change() => return Ok(()),
                }
            }
            let request_cancel = cancellation.child_token();
            let after = cursor;
            let request = async {
                if let Some(batch) = snapshot {
                    return Ok(batch);
                }
                match after {
                    Some(after) => source::wait(after, &request_cancel).await,
                    None => source::pending(&request_cancel).await,
                }
            };
            tokio::pin!(request);
            let batch = tokio::select! {
                biased;
                _ = cancellation.cancelled() => {
                    request_cancel.cancel();
                    let _ = request.await;
                    return Err(SourceError::Cancelled);
                }
                _ = activation.changed() => {
                    request_cancel.cancel();
                    let _ = request.await;
                    return Ok(());
                }
                _ = store.await_source_change() => {
                    request_cancel.cancel();
                    let _ = request.await;
                    return Ok(());
                }
                result = &mut request => result?,
            };
            for event in &batch.events {
                alarm::deliver(&store, &service, &routes, event).await?;
            }
            // A partial write is safe to replay. Each reminder carries its stable Coordinator ID.
            for route in routes {
                store
                    .advance_event_route(route.id, batch.cursor)
                    .await
                    .map_err(|_| SourceError::Unavailable)?;
            }
            cursor = Some(batch.cursor);
            Ok(())
        }
        .await;
        match result {
            Ok(()) => {
                retry = RETRY_INITIAL;
                last_error = None;
            }
            Err(SourceError::Cancelled) => return,
            Err(error) => {
                cursor = None;
                if checking_source || store.alarm_delivery_available() {
                    store.set_alarm_delivery_available(false);
                }
                if last_error.as_ref() != Some(&error) {
                    tracing::warn!(?error, "Coordinator review reminder source unavailable");
                    last_error = Some(error);
                }
                tokio::select! {
                    _ = cancellation.cancelled() => return,
                    _ = tokio::time::sleep(retry) => {}
                }
                retry = (retry * 2).min(RETRY_MAX);
            }
        }
    }
}
