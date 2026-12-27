//! Saves persistent root thread IDs and restores them through the shared internal resume path.
//! Recovery uses normal cold-resume semantics without delaying readiness for runtime loading.
//! Already-loaded runtimes remain owned by their current clients.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::time::Instant;

use crate::request_processors::ThreadRequestProcessor;
use crate::request_processors::ThreadResumeTarget;
use crate::request_serialization::RequestSerializationAccess;
use crate::request_serialization::RequestSerializationQueueKey;
use crate::request_serialization::RequestSerializationQueues;
use crate::turn_admission::TurnAdmission;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_transport::daemon_recovery;
use codex_protocol::ThreadId;
use codex_protocol::mcp::ClientMcpExtensions;
use futures::StreamExt;
use tokio::sync::oneshot;

// Each cold start can own a decoded model context and start subprocesses.
const MAX_CONCURRENT_RESTORES: usize = 4;

/// Stop and dispatch compete for the same interrupted turn. Only the winner
/// can consume it. A stale Stop must never target a replacement turn.
#[derive(Default)]
pub(crate) struct PendingDaemonTurns(std::sync::Mutex<HashMap<ThreadId, String>>);

impl PendingDaemonTurns {
    pub(crate) fn register(&self, snapshot: &daemon_recovery::RecoverySnapshot) {
        let mut pending = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (id, turn) in &snapshot.interrupted {
            if let Ok(thread_id) = ThreadId::from_string(id)
                && thread_id.to_string() == *id
            {
                pending.insert(thread_id, turn.turn_id.clone());
            }
        }
    }

    pub(crate) fn take(&self, thread_id: ThreadId, turn_id: &str) -> bool {
        let mut pending = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if pending.get(&thread_id).is_some_and(|id| id == turn_id) {
            pending.remove(&thread_id);
            return true;
        }
        false
    }
}

pub(crate) async fn snapshot(
    path: PathBuf,
    saved: daemon_recovery::RecoverySnapshot,
) -> io::Result<()> {
    // A forced exit must not wait for file I/O in Tokio's blocking pool.
    let (result_tx, result_rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("daemon-snapshot".into())
        .spawn(move || {
            let result = daemon_recovery::write_snapshot(&path, &saved);
            if result.is_err()
                && let Err(err) = std::fs::remove_file(&path)
                && err.kind() != io::ErrorKind::NotFound
            {
                tracing::warn!("failed to clear stale daemon recovery file: {err}");
            }
            let _ = result_tx.send(result);
        })?;
    result_rx.await.map_err(io::Error::other)?
}

/// Consume the handoff before serving requests, then restore runtimes in the background.
pub(crate) async fn start_recovery(
    path: PathBuf,
    processor: std::sync::Arc<crate::message_processor::MessageProcessor>,
) -> io::Result<tokio::task::JoinHandle<()>> {
    let candidates = tokio::task::spawn_blocking(move || {
        let candidates = daemon_recovery::read_snapshot(&path);
        // Even malformed or temporarily unreadable snapshots belong to this generation only.
        match std::fs::remove_file(&path) {
            Ok(()) => candidates,
            Err(err) if err.kind() == io::ErrorKind::NotFound => candidates,
            Err(err) => Err(err),
        }
    })
    .await
    .map_err(io::Error::other)??;
    Ok(processor.start_daemon_thread_recovery(candidates))
}

/// Submit interrupted turns first. Each restore owns the same queue as a client resume
/// for its canonical ID, so unrelated roots can use shared thread-list permits.
pub(crate) async fn restore_threads(
    mut snapshot: daemon_recovery::RecoverySnapshot,
    processor: &ThreadRequestProcessor,
    queues: &RequestSerializationQueues,
    admission: &TurnAdmission,
) {
    let started = Instant::now();
    let (active, idle): (Vec<_>, Vec<_>) = snapshot
        .loaded
        .into_iter()
        .filter_map(|id| {
            let thread_id = ThreadId::from_string(&id).ok()?;
            // Snapshot writers always use canonical IDs. Never schedule an alias twice.
            (thread_id.to_string() == id).then(|| (thread_id, snapshot.interrupted.remove(&id)))
        })
        .partition(|(_, saved)| saved.is_some());
    tracing::info!(
        interrupted = active.len(),
        idle = idle.len(),
        "starting daemon thread recovery"
    );
    futures::stream::iter(active.into_iter().chain(idle))
        .for_each_concurrent(MAX_CONCURRENT_RESTORES, |(thread_id, saved)| async move {
            let pending = saved.as_ref().map(|turn| turn.turn_id.clone());
            let worker = processor.clone();
            let admission = admission.clone();
            let (mut finished, wait) = oneshot::channel();
            queues
                .enqueue_background(
                    RequestSerializationQueueKey::Thread {
                        thread_id: thread_id.to_string(),
                    },
                    RequestSerializationAccess::Exclusive,
                    async move {
                        let Ok(_permit) = admission.admit() else {
                            return;
                        };
                        let restoring = Instant::now();
                        let interrupted = saved.is_some();
                        let resume = Box::pin(worker.thread_resume(
                            ThreadResumeTarget::DaemonRecovery(saved),
                            ThreadResumeParams {
                                thread_id: thread_id.to_string(),
                                exclude_turns: true,
                                ..Default::default()
                            },
                            /*app_server_client_name*/ None,
                            /*app_server_client_version*/ None,
                            ClientMcpExtensions::default(),
                        ));
                        // Aborting startup also cancels restores already waiting in RPC queues.
                        let result = tokio::select! {
                            biased;
                            _ = finished.closed() => return,
                            result = resume => result,
                        };
                        tracing::info!(
                            %thread_id,
                            interrupted,
                            wait_ms = restoring.duration_since(started).as_millis(),
                            restore_ms = restoring.elapsed().as_millis(),
                            success = result.is_ok(),
                            "daemon thread restore finished"
                        );
                        if let Err(err) = result {
                            tracing::warn!(%thread_id, code = err.code, "failed to restore saved daemon thread");
                        }
                        let _ = finished.send(());
                    },
                )
                .await;
            let _ = wait.await;
            if let Some(turn_id) = pending {
                // Clear an unclaimed entry on a failed, draining or ineligible resume.
                processor.pending_daemon_turns.take(thread_id, &turn_id);
            }
        })
        .await;
}
